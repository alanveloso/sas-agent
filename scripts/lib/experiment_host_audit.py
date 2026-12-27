#!/usr/bin/env python3
"""Read-only host inventory, historical comparison and admission audit."""

from __future__ import annotations

import argparse
import ast
import copy
import csv
import hashlib
import ipaddress
import json
import math
import os
import platform
import random
import re
import shutil
import stat
import subprocess
import sys
import time
import types
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

ROOT = Path(__file__).resolve().parents[2]
VERSION = "1.0.0"
HISTORICAL = "evidence/experiments"
def _load_historical_evidence():
    import types
    path = ROOT / "scripts/lib/historical_evidence.py"
    module = types.ModuleType("_sas_historical_evidence")
    module.__file__ = str(path)
    exec(compile(path.read_text(encoding="utf-8"), str(path), "exec"), module.__dict__)
    return module


history_compat = _load_historical_evidence()
CAMPAIGNS = (history_compat.BASELINE_20261112, history_compat.BASELINE_20261113)
KNOWN_UNTRACKED = history_compat.KNOWN_LOCAL_ARCHIVES
PROFILES = (
    "benchmarks/profiles/cbrs_winnforum.json",
    "benchmarks/profiles/br_anatel_privativa.json",
    "configs/profiles/cbrs_winnforum.json",
    "configs/profiles/br_anatel_privativa.json",
)
DEPENDENCY_FILES = ("requirements.txt", "benchmarks/requirements.txt", "Dockerfile",
                    "Dockerfile.core", "Dockerfile.harness")
SCRIPTS = (
    "scripts/lib/experiment_host_audit.py", "scripts/lib/historical_evidence.py", "scripts/evaluate.sh",
    "scripts/lib/run_campaign.sh", "scripts/lib/preflight_host.sh",
    "scripts/build_images.sh", "benchmarks/load/build_images.sh",
    "benchmarks/load/common.py", "benchmarks/load/unified_coldstart.py",
    "benchmarks/load/lifecycle_decomp_bench.py",
    "benchmarks/load/integrated_band_profile_bench.py",
    "benchmarks/load/integrated_band_profile_plan.py",
    "benchmarks/load/provisioning_validation.py",
    "benchmarks/load/persistent_mtls_revocation_bench.py",
    "benchmarks/load/readiness_polling_sensitivity.py",
    "analysis/provisioning_uncertainty.py", "analysis/statistics.py",
)
PRODUCTION = ("main.py", "main_core.py", "database.py", "services", "routes",
              "models", "schemas", "domain", "configs", "requirements.txt",
              "Dockerfile", "Dockerfile.core")
PACKAGES = ("httpx", "psutil", "fastapi", "uvicorn", "sqlalchemy", "numpy",
            "scipy", "pandas", "statsmodels", "matplotlib", "psycopg", "cryptography")
REQUIRED_PACKAGES = ("httpx", "psutil")
TARGETS = {
    "readiness_polling_sensitivity": [19717],
    "integrated_band_profile": list(range(21000, 21006)),
    "provisioning_validation": list(range(19200, 19205)),
    "persistent_mtls_revocation": [],
}
LIMITS = {
    "max_temp_c": 65.0,
    "max_load_1m": 1.0,
    "max_cpu_busy_pct": 10.0,
    "min_available_memory_mb": 4096.0,
    "min_campaign_disk_gib": 20.0,
    "min_docker_disk_gib": 15.0,
}
UPDATE_UNITS = (
    "unattended-upgrades.service", "apt-daily.service", "apt-daily-upgrade.service",
    "packagekit.service", "snapd.service", "fwupd.service",
)
POWER_UNITS = (
    "power-profiles-daemon.service", "tlp.service", "thermald.service",
    "tuned.service", "auto-cpufreq.service", "upower.service",
)
PACKAGE_LOCKS = (
    "/var/lib/dpkg/lock-frontend", "/var/lib/dpkg/lock",
    "/var/lib/apt/lists/lock", "/var/cache/apt/archives/lock",
)
COMMON_FUNCTIONS = {
    "utc_now_iso", "sha256_file", "package_versions", "git_snapshot",
    "host_load_snapshot", "cpu_freq_snapshot", "thermal_throttling_hints",
    "wait_thermal_gate", "write_manifest",
}

PYTHON_PROBE = r"""
import json, platform, sqlite3, ssl, sys
from importlib import metadata
names = json.loads(sys.argv[1])
packages = {}
for name in names:
    try:
        packages[name] = metadata.version(name)
    except metadata.PackageNotFoundError:
        packages[name] = None
print(json.dumps({
    "executable": sys.executable, "version": platform.python_version(),
    "prefix": sys.prefix, "base_prefix": sys.base_prefix,
    "virtual_environment": sys.prefix != sys.base_prefix,
    "openssl": ssl.OPENSSL_VERSION, "sqlite": sqlite3.sqlite_version,
    "packages": packages,
}))
"""


def load_common(repo: Path) -> types.ModuleType:
    """Load the existing telemetry functions privately, even when httpx is absent."""
    path = repo / "benchmarks/load/common.py"
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    body: list[ast.stmt] = []
    for node in tree.body:
        if isinstance(node, (ast.Import, ast.ImportFrom)):
            names = [a.name for a in node.names] if isinstance(node, ast.Import) else [node.module]
            if "httpx" not in names:
                body.append(node)
        elif isinstance(node, ast.FunctionDef) and node.name in COMMON_FUNCTIONS:
            body.append(node)
    module = types.ModuleType("_experiment_host_audit_common")
    module.__file__ = str(path)
    exec(compile(ast.Module(body=body, type_ignores=[]), str(path), "exec"), module.__dict__)
    missing = COMMON_FUNCTIONS - set(module.__dict__)
    if missing:
        raise RuntimeError("missing shared telemetry functions: " + ", ".join(sorted(missing)))
    return module


def utc() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def number(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        result = float(value)
        return result if math.isfinite(result) else None
    except (TypeError, ValueError):
        return None


def integer(value: Any) -> int | None:
    n = number(value)
    return int(n) if n is not None else None


def historical_field(entry: Any, field: str, key: str = "value") -> Any:
    """Read a historical field whose name is a literal key containing dots."""
    fields = get(entry, "fields")
    if not isinstance(fields, dict):
        return None
    record = fields.get(field)
    return record.get(key) if isinstance(record, dict) else None


def missing(value: Any) -> bool:
    return value is None or value == "" or value == "unknown" or value == []


def get(data: Any, path: str, default: Any = None) -> Any:
    for key in path.split("."):
        if not isinstance(data, dict) or key not in data:
            return default
        data = data[key]
    return data


def within(path: Path, parent: Path) -> bool:
    try:
        path.resolve().relative_to(parent.resolve())
        return True
    except ValueError:
        return False


def redact(value: Any, repo: Path | None = None) -> Any:
    """Remove local home-directory prefixes from recorded paths."""
    if isinstance(value, dict):
        return {k: redact(v, repo) for k, v in value.items()}
    if isinstance(value, list):
        return [redact(v, repo) for v in value]
    if isinstance(value, str):
        home = str(Path.home())
        if home not in ("", "/") and home in value:
            value = value.replace(home, "~")
        return re.sub(r"/home/[^/\s]+", "/home/<user>", value)
    return value


def historical_model(hostname: Any) -> str | None:
    if not isinstance(hostname, str):
        return None
    match = re.search(r"(ThinkPad[-A-Za-z0-9 ]+)", hostname)
    return match.group(1).strip() if match else None


def normalized_model(value: Any) -> str:
    return re.sub(r"[^a-z0-9]", "", str(value).lower())


class Host:
    """Read-only access to selected host files and an allowlist of query commands."""

    def __init__(self, repo: Path = ROOT, system: Path = Path("/")):
        self.repo = repo.resolve()
        self.system = system
        self.common = load_common(self.repo)

    def p(self, path: str) -> Path:
        return self.system / path.lstrip("/")

    def read(self, path: str | Path) -> str | None:
        p = path if isinstance(path, Path) else self.p(path)
        try:
            return p.read_text(encoding="utf-8", errors="replace").strip()
        except OSError:
            return None

    def glob(self, pattern: str) -> list[Path]:
        return sorted(self.system.glob(pattern.lstrip("/")))

    @staticmethod
    def allowed(args: list[str]) -> bool:
        if not args:
            return False
        exe, rest = args[0], args[1:]
        if exe == "docker":
            if rest[:1] in (["version"], ["info"], ["ps"]):
                return "--format" in rest
            if rest[:2] == ["image", "inspect"]:
                return "--format" in rest
            if rest == ["context", "show"]:
                return True
            return rest[:2] == ["context", "inspect"] and "--format" in rest
        if exe == "git":
            return bool(rest) and rest[0] in {"rev-parse", "status", "ls-tree", "ls-files", "branch"} \
                and (rest[0] != "branch" or rest == ["branch", "--show-current"])
        if exe == "timedatectl":
            return rest[:1] == ["show"]
        if exe == "powerprofilesctl":
            return rest == ["get"]
        if exe == "systemctl":
            return rest[:1] == ["show"]
        if exe == "lsblk":
            return rest == ["--json", "--bytes", "--output",
                            "NAME,TYPE,SIZE,ROTA,TRAN,FSTYPE,MOUNTPOINT"]
        if exe == "findmnt":
            return rest[:4] == ["--noheadings", "--output", "FSTYPE", "--target"]
        if exe == "systemd-detect-virt":
            return rest == []
        return len(rest) == 4 and rest[:3] == ["-B", "-c", PYTHON_PROBE]

    def run(self, args: list[str], timeout: float = 10) -> str | None:
        if not self.allowed(args):
            raise ValueError("command is not an allowed read-only audit query")
        env = {**os.environ, "LC_ALL": "C", "GIT_OPTIONAL_LOCKS": "0",
               "PYTHONDONTWRITEBYTECODE": "1"}
        try:
            proc = subprocess.run(args, cwd=str(self.repo), env=env, capture_output=True,
                                  text=True, timeout=timeout, check=False)
        except (OSError, subprocess.SubprocessError):
            return None
        if proc.returncode == 0:
            # Preserve leading spaces: porcelain Git status uses them.
            return proc.stdout.rstrip("\n")
        if args == ["systemd-detect-virt"] and proc.stdout.strip() == "none":
            return "none"
        return None

    def json_cmd(self, args: list[str]) -> Any:
        out = self.run(args)
        if out is None:
            return None
        try:
            return json.loads(out)
        except ValueError:
            return None

    def read_blob(self, object_id: str) -> bytes | None:
        if not re.fullmatch(r"[0-9a-f]{40,64}", object_id):
            return None
        try:
            proc = subprocess.run(
                ["git", "cat-file", "blob", object_id], cwd=str(self.repo),
                env={**os.environ, "GIT_OPTIONAL_LOCKS": "0"},
                capture_output=True, timeout=10, check=False)
            return proc.stdout if proc.returncode == 0 else None
        except (OSError, subprocess.SubprocessError):
            return None

    def digest(self, path: Path) -> str | None:
        try:
            return self.common.sha256_file(path) if path.is_file() else None
        except OSError:
            return None


# ---------------------------------------------------------------------------
# Historical references
# ---------------------------------------------------------------------------

TRANSIENT = {
    "observed.temperature_tctl_c", "observed.load_1m", "observed.cpu_busy_pct",
    "observed.available_memory_mb", "observed.frequency_mhz_mean",
    "observed.swap_activity", "observed.disk_free_gib",
}

FIELD_LABELS = (
    "hardware.model", "hardware.manufacturer", "hardware.cpu_model",
    "hardware.architecture", "hardware.physical_cores", "hardware.logical_cpus",
    "hardware.smt_active", "hardware.memory_total_mb", "hardware.bios_version",
    "hardware.microcode", "hardware.virtualization", "hardware.filesystem",
    "os.distribution", "os.version", "os.kernel", "os.architecture",
    "os.power_profile", "os.ac_power", "cpu.scaling_driver", "cpu.governors",
    "cpu.energy_performance_preference", "cpu.boost", "cpu.amd_pstate",
    "python.version", "python.openssl", "python.sqlite",
    "docker.client_version", "docker.server_version", "docker.mode",
    "docker.cgroup_version", "docker.storage_driver", "docker.logging_driver",
    "docker.image_id", "docker.image_digest", "git.commit",
    *("python.packages." + p for p in PACKAGES),
    *sorted(TRANSIENT),
)


def parse_platform(value: Any) -> tuple[str | None, str | None]:
    if not isinstance(value, str):
        return None, None
    m = re.match(r"Linux-(.+)-(x86_64|aarch64|arm64|i686)(?:-with-.*)?$", value)
    return (m.group(1), m.group(2)) if m else (None, None)


def load_historical(host: Host) -> dict[str, Any]:
    repo = host.repo
    sources: dict[str, str | None] = {}
    issues: list[dict[str, str]] = []
    campaigns: dict[str, Any] = {}

    def read_source(rel: str, kind: str = "json") -> Any:
        path = repo / rel
        sources[rel] = host.digest(path)
        if sources[rel] is None:
            issues.append({"source": rel, "issue": "missing_or_unreadable"})
            return {} if kind == "json" else ""
        try:
            text = path.read_text(encoding="utf-8")
            if kind == "json":
                data = json.loads(text)
                if not isinstance(data, dict):
                    raise ValueError("expected object")
                return data
            return text
        except (OSError, ValueError):
            issues.append({"source": rel, "issue": "invalid"})
            return {} if kind == "json" else ""

    raw: dict[str, Any] = {}
    for campaign in CAMPAIGNS:
        directory = history_compat.campaign_directory(repo / HISTORICAL, campaign)
        base = f"{HISTORICAL}/meta/campaigns/{directory}"
        fields: dict[str, Any] = {}
        entry: dict[str, Any] = {"fields": fields, "files": {}, "configuration": {},
                                 "thermal_records": []}
        campaigns[campaign] = entry

        def add(field: str, value: Any, source: str, key: str = "") -> None:
            if missing(value):
                return
            ref = f"{source}#{key}" if key else source
            observation = {"value": value, "source": ref}
            if field not in fields:
                fields[field] = {"value": value, "source": ref, "observations": [observation]}
            else:
                fields[field]["observations"].append(observation)

        paths = {name: f"{base}/{name}" for name in (
            "protocol_frozen.json", "preflight_snapshot.json", history_compat.HISTORICAL_PREFLIGHT_FILE,
            "agent_sha.txt", "image_id.txt")}
        protocol = read_source(paths["protocol_frozen.json"])
        snapshot = read_source(paths["preflight_snapshot.json"])
        text = read_source(paths[history_compat.HISTORICAL_PREFLIGHT_FILE], "text")
        agent = read_source(paths["agent_sha.txt"], "text").strip()
        image = read_source(paths["image_id.txt"], "text").strip()
        raw[campaign] = protocol

        pp, sp, tp = paths["protocol_frozen.json"], paths["preflight_snapshot.json"], paths[history_compat.HISTORICAL_PREFLIGHT_FILE]
        add("git.commit", protocol.get("host_commit"), pp, "host_commit")
        add("git.commit", snapshot.get("host_commit"), sp, "host_commit")
        add("git.commit", agent, paths["agent_sha.txt"])
        add("docker.image_id", protocol.get("image_id"), pp, "image_id")
        add("docker.image_id", snapshot.get("image_id"), sp, "image_id")
        add("docker.image_id", image, paths["image_id.txt"])

        text_fields = {
            "kernel": (r"^\s*\[OK\]\s+Kernel:\s*(.+)$", "os.kernel"),
            "os": (r"^\s*\[OK\]\s+OS:\s*(.+)$", "os.distribution"),
            "docker": (r"Docker daemon is available \(server ([^)]+)\)", "docker.server_version"),
            "cpus": (r"Logical CPUs:\s*(\d+)", "hardware.logical_cpus"),
            "cpu": (r"^\s*\[OK\]\s+CPU:\s*(.+)$", "hardware.cpu_model"),
            "governor": (r"CPU governor:\s*(.+)$", "cpu.governors"),
            "boost": (r"Turbo/boost state:\s*(.+)$", "cpu.boost"),
            "python": (r"^\s*\[OK\]\s+Python:\s*Python\s+(\S+)", "python.version"),
            "image": (r"Image ID:\s*(\S+)", "docker.image_id"),
            "digest": (r"Image digest:\s*(\S+)", "docker.image_digest"),
            "commit": (r"^\s*\[OK\]\s+Commit:\s*(\S+)", "git.commit"),
            "temp": (r"CPU Tctl:\s*([-0-9.]+)°C", "observed.temperature_tctl_c"),
            "load": (r"1-minute load average:\s*([-0-9.]+)", "observed.load_1m"),
            "busy": (r"CPU busy:\s*([-0-9.]+)%", "observed.cpu_busy_pct"),
            "memory": (r"Available memory:\s*([-0-9.]+)\s*MB", "observed.available_memory_mb"),
            "disk": (r"Repository filesystem free:\s*([-0-9.]+)\s*GB", "observed.disk_free_gib"),
        }
        for line_no, line in enumerate(text.splitlines(), 1):
            for _, (pattern, field) in text_fields.items():
                m = re.search(pattern, line)
                if not m:
                    continue
                value: Any = m.group(1).strip()
                if field == "cpu.governors":
                    value = [value]
                elif field == "hardware.logical_cpus":
                    value = int(value)
                elif field in TRANSIENT:
                    value = number(value)
                add(field, value, tp, f"line:{line_no}")
            host_match = re.match(r"Host:\s*(.+)", line)
            if host_match:
                add("hardware.model", historical_model(host_match.group(1).strip()),
                    tp, f"line:{line_no}")
            if "AC power is connected." in line:
                add("os.ac_power", True, tp, f"line:{line_no}")
            elif "AC power is not connected." in line:
                add("os.ac_power", False, tp, f"line:{line_no}")
            if "No swap activity detected." in line:
                add("observed.swap_activity", False, tp, f"line:{line_no}")
            elif "Swap activity detected:" in line:
                add("observed.swap_activity", True, tp, f"line:{line_no}")

        kernel, arch = parse_platform(snapshot.get("platform"))
        add("os.kernel", kernel, sp, "platform")
        add("os.architecture", arch, sp, "platform")
        add("hardware.architecture", arch, sp, "platform")
        py = snapshot.get("python")
        add("python.version", py.split()[0] if isinstance(py, str) and py.split() else None, sp, "python")
        add("docker.server_version", snapshot.get("docker"), sp, "docker")
        gov = get(snapshot, "cpu_freq.governor")
        add("cpu.governors", [gov] if gov else None, sp, "cpu_freq.governor")
        add("os.ac_power", snapshot.get("ac_power"), sp, "ac_power")
        for field, key in (
            ("observed.temperature_tctl_c", "temperature_tctl_c"),
            ("observed.load_1m", "loadavg_1m"),
            ("observed.cpu_busy_pct", "cpu_percent_prior"),
            ("observed.frequency_mhz_mean", "cpu_freq.freq_mhz_mean"),
            ("observed.disk_free_gib", "disk_free_gb"),
        ):
            add(field, get(snapshot, key), sp, key)

        dist = historical_field(entry, "os.distribution")
        if isinstance(dist, str):
            m = re.search(r"\b(\d+(?:\.\d+)+)\b", dist)
            if m:
                add("os.version", m.group(1), fields["os.distribution"]["source"])

        for rel, digest in (protocol.get("script_sha256") or {}).items():
            if isinstance(rel, str) and isinstance(digest, str):
                entry["files"][rel] = {"value": digest, "source": f"{pp}#script_sha256.{rel}"}
        entry["image_files"] = {
            rel: {"value": item.get("image"), "source": f"{pp}#agent_image_file_match.{rel}.image"}
            for rel, item in (protocol.get("agent_image_file_match") or {}).items()
            if isinstance(item, dict)
        }
        for key in ("campaign_id", "frozen_at_utc", "branch", "image_tag", "seed",
                    "smoke", "thermal_gate", "params"):
            if key in protocol:
                entry["configuration"][key] = {"value": protocol[key], "source": f"{pp}#{key}"}
        entry["preflight_findings"] = [
            {"source": f"{tp}#line:{i}", "level": m.group(1).lower(), "message": m.group(2)}
            for i, line in enumerate(text.splitlines(), 1)
            if (m := re.match(r"\s*\[(FAIL|WARN)\]\s*(.+)", line))
        ]

        thermal_dir = repo / HISTORICAL / "meta/host_telemetry" / history_compat.campaign_directory(
            repo / HISTORICAL, campaign, "host_telemetry")
        for path in sorted(thermal_dir.glob("thermal_gate_*.json")):
            rel = str(path.relative_to(repo))
            record = read_source(rel)
            entry["thermal_records"].append({
                "source": rel,
                **{k: record.get(k) for k in (
                    "timestamp_utc", "passed", "sensor", "max_tctl_c_threshold",
                    "max_load1_threshold", "max_cpu_pct_threshold")},
            })

    manifests = sorted((repo / HISTORICAL / "coldstart").glob("*manifest*.json"))
    manifests += sorted((repo / HISTORICAL / "lifecycle").rglob("*manifest*.json"))
    unassigned = []
    for path in manifests:
        rel = str(path.relative_to(repo))
        data = read_source(rel)
        commit = get(data, "git.commit")
        owners = [c for c in CAMPAIGNS if commit and raw[c].get("host_commit") == commit]
        if len(owners) != 1:
            unassigned.append(rel)
            continue
        fields = campaigns[owners[0]]["fields"]

        def put(field: str, value: Any, key: str) -> None:
            if missing(value):
                return
            obs = {"value": value, "source": f"{rel}#{key}"}
            if field not in fields:
                fields[field] = {**obs, "observations": [obs]}
            else:
                fields[field]["observations"].append(obs)

        put("git.commit", commit, "git.commit")
        put("python.version", data.get("python_version"), "python_version")
        put("docker.server_version", data.get("docker_version"), "docker_version")
        put("hardware.cpu_model", data.get("cpu_model"), "cpu_model")
        put("hardware.architecture", data.get("machine"), "machine")
        put("hardware.logical_cpus", integer(data.get("cpu_count")), "cpu_count")
        put("hardware.model", historical_model(data.get("node")), "node")
        kernel, arch = parse_platform(data.get("platform"))
        put("os.kernel", kernel, "platform")
        put("os.architecture", arch, "platform")
        for name, version in (data.get("packages") or {}).items():
            if name in PACKAGES:
                put(f"python.packages.{name}", version, f"packages.{name}")
        mem = re.match(r"MemTotal:\s*(\d+)\s*kB", str(data.get("meminfo_total") or ""))
        if mem:
            put("hardware.memory_total_mb", int(mem.group(1)) / 1024, "meminfo_total")
        lscpu = {}
        for line in str(data.get("lscpu") or "").splitlines():
            if ":" in line:
                k, v = line.split(":", 1)
                lscpu[k.strip()] = v.strip()
        cores, sockets = integer(lscpu.get("Core(s) per socket")), integer(lscpu.get("Socket(s)"))
        if cores is not None and sockets is not None:
            put("hardware.physical_cores", cores * sockets, "lscpu.Core(s) per socket,Socket(s)")
        threads = integer(lscpu.get("Thread(s) per core"))
        if threads is not None:
            put("hardware.smt_active", threads > 1, "lscpu.Thread(s) per core")
        image_info = data.get("image") or {}
        if isinstance(image_info, dict):
            put("docker.image_digest", image_info.get("digest"), "image.digest")
            put("docker.image_id", image_info.get("id"), "image.id")
        for name, digest in (data.get("script_hashes") or {}).items():
            candidate = f"benchmarks/load/{name}"
            if isinstance(digest, str) and candidate not in campaigns[owners[0]]["files"]:
                campaigns[owners[0]]["files"][candidate] = {
                    "value": digest, "source": f"{rel}#script_hashes.{name}"}
        config = campaigns[owners[0]]["configuration"]
        for key in ("readiness_polling_policy",):
            if key in data:
                config.setdefault(key, {"value": data[key], "source": f"{rel}#{key}"})

    # Recover historical profile and dependency hashes from the recorded Git commits.
    for campaign in CAMPAIGNS:
        entry = campaigns[campaign]
        commit = raw[campaign].get("host_commit")
        entry["production_tree"] = None
        if isinstance(commit, str) and re.fullmatch(r"[0-9a-f]{40}", commit):
            entry["production_tree"] = git_tree(host, commit)
            for rel in (*PROFILES, *DEPENDENCY_FILES):
                if rel in entry["files"]:
                    continue
                # Hashing historical blobs is done through the dedicated reader below.
                blob = git_blob(host, commit, rel)
                if blob is not None:
                    entry["files"][rel] = {
                        "value": hashlib.sha256(blob).hexdigest(),
                        "source": f"git:{commit}:{rel}",
                    }
        for field in FIELD_LABELS:
            entry["fields"].setdefault(field, {"value": None, "source": None, "observations": []})

    differences = []
    if len(CAMPAIGNS) == 2:
        a, b = (campaigns[c] for c in CAMPAIGNS)
        for group in ("fields", "files", "configuration"):
            for key in sorted(set(a[group]) | set(b[group])):
                av, bv = get(a, f"{group}", {}).get(key, {}), b[group].get(key, {})
                left, right = av.get("value"), bv.get("value")
                if left != right:
                    differences.append({
                        "group": group, "field": key,
                        CAMPAIGNS[0]: {"value": left, "source": av.get("source")},
                        CAMPAIGNS[1]: {"value": right, "source": bv.get("source")},
                        "transient": group == "fields" and key in TRANSIENT,
                    })
    return {
        "campaigns": campaigns, "differences_between_campaigns": differences,
        "sources_sha256": sources, "issues": issues, "unassigned_manifests": unassigned,
        "notes": [
            "Os valores históricos são lidos das evidências; campos ausentes permanecem nulos.",
            "Valores instantâneos históricos são descritivos e não constituem limites de reprodução.",
            "Nomes de host foram reduzidos ao modelo do equipamento para minimizar dados pessoais.",
        ],
    }


def git_tree(host: Host, commit: str) -> dict[str, str] | None:
    out = host.run(["git", "ls-tree", "-r", "-z", commit, "--", *PRODUCTION])
    if out is None:
        return None
    result = {}
    for item in out.split("\0"):
        if not item or "\t" not in item:
            continue
        meta, name = item.split("\t", 1)
        parts = meta.split()
        if len(parts) == 3 and parts[1] == "blob":
            result[name] = parts[2]
    return result


def git_blob(host: Host, commit: str, rel: str) -> bytes | None:
    # Use git cat-file only for immutable historical blobs.
    if not re.fullmatch(r"[0-9a-f]{40}", commit) or rel.startswith("/") or ".." in Path(rel).parts:
        return None
    tree = host.run(["git", "ls-tree", "-z", commit, "--", rel])
    if not tree:
        return None
    meta = tree.split("\t", 1)[0].split()
    if len(meta) != 3 or meta[1] != "blob":
        return None
    return host.read_blob(meta[2])


# ---------------------------------------------------------------------------
# Current inventory
# ---------------------------------------------------------------------------

def key_values(text: str | None, separator: str = ":") -> dict[str, str]:
    result = {}
    for line in (text or "").splitlines():
        if separator in line:
            k, v = line.split(separator, 1)
            result[k.strip()] = v.strip()
    return result


def existing_parent(path: Path) -> Path:
    path = path.absolute()
    while not path.exists() and path != path.parent:
        path = path.parent
    return path


def filesystem(host: Host, path: Path | None) -> dict[str, Any]:
    if path is None:
        return {"available": False, "free_gib": None, "total_gib": None, "type": None}
    parent = existing_parent(path)
    try:
        usage = shutil.disk_usage(parent)
    except OSError:
        return {"available": False, "free_gib": None, "total_gib": None, "type": None}
    return {
        "available": True, "path": str(parent),
        "free_gib": usage.free / (1 << 30), "total_gib": usage.total / (1 << 30),
        "type": host.run(["findmnt", "--noheadings", "--output", "FSTYPE",
                          "--target", str(parent)]),
    }


def memory(host: Host) -> dict[str, Any]:
    values = {}
    for k, v in key_values(host.read("/proc/meminfo")).items():
        n = number(v.split()[0]) if v.split() else None
        if n is not None:
            values[k] = n / 1024
    total, free = values.get("SwapTotal"), values.get("SwapFree")
    return {
        "total_mb": values.get("MemTotal"),
        "available_mb": values.get("MemAvailable"),
        "swap_total_mb": total,
        "swap_used_mb": total - free if total is not None and free is not None else None,
    }


def counters(host: Host) -> dict[str, Any]:
    vm = {}
    for line in (host.read("/proc/vmstat") or "").splitlines():
        parts = line.split()
        if len(parts) == 2 and parts[0] in ("pswpin", "pswpout"):
            vm[parts[0]] = integer(parts[1])
    disks = {}
    for line in (host.read("/proc/diskstats") or "").splitlines():
        parts = line.split()
        if len(parts) >= 14:
            name = parts[2]
            if host.p(f"/sys/block/{name}").exists() and not name.startswith(("loop", "ram")):
                try:
                    disks[name] = {
                        "read_sectors": int(parts[5]), "write_sectors": int(parts[9]),
                        "io_ms": int(parts[12]),
                    }
                except ValueError:
                    pass
    return {"time": time.monotonic(), "swap": vm, "disks": disks,
            "processes": process_sample(host)}


def process_sample(host: Host) -> dict[int, dict[str, Any]] | None:
    proc = host.p("/proc")
    try:
        entries = list(proc.iterdir())
    except OSError:
        return None
    result = {}
    for entry in entries:
        if not entry.name.isdigit():
            continue
        stat = host.read(entry / "stat")
        name = host.read(entry / "comm")
        if not stat or name is None or ")" not in stat:
            continue
        try:
            tail = stat.rsplit(")", 1)[1].split()
            ticks = int(tail[11]) + int(tail[12])
            started = int(tail[19])
        except (IndexError, ValueError):
            continue
        status = key_values(host.read(entry / "status"))
        rss = status.get("VmRSS", "").split()
        io = key_values(host.read(entry / "io"))
        read_bytes, write_bytes = integer(io.get("read_bytes")), integer(io.get("write_bytes"))
        result[int(entry.name)] = {
            "name": name, "ticks": ticks, "started": started,
            "memory_mb": int(rss[0]) / 1024 if rss and rss[0].isdigit() else None,
            "io_bytes": read_bytes + write_bytes
            if read_bytes is not None and write_bytes is not None else None,
        }
    return result


PROCESS_CATEGORIES = {
    "updates": r"^(apt|apt-get|aptitude|dpkg|unattended.*|packagekit.*|snapd|snap|fwupd.*)$",
    "compilation": r"^(cc|cc1|cc1plus|gcc.*|g\+\+.*|clang.*|make|gmake|cmake|ninja|rustc|cargo|go|javac|ld|ld\.lld|docker-buildx.*)$",
    "development_browser": r"^(code.*|cursor.*|idea.*|pycharm.*|java|chrome.*|chromium.*|firefox.*|brave.*|msedge.*|teams.*|zoom|slack|node|electron)$",
    "sync_backup": r"^(dropbox.*|onedrive.*|rclone|syncthing.*|nextcloud.*|tracker.*|localsearch.*|baloo.*|updatedb|plocate|borg|restic|deja-dup.*|rsync|timeshift.*)$",
}
PACKAGE_PROCESSES = {"apt", "apt-get", "aptitude", "dpkg", "unattended-upgr", "packagekitd"}


def category(name: str) -> str | None:
    for label, pattern in PROCESS_CATEGORIES.items():
        if re.match(pattern, name.lower()):
            return label
    return None


def summarize_processes(before: dict | None, after: dict | None, elapsed: float) -> dict[str, Any]:
    if before is None or after is None or elapsed <= 0:
        return {"available": False}
    try:
        ticks = os.sysconf("SC_CLK_TCK")
    except (ValueError, OSError):
        ticks = 100
    rows = []
    for pid, cur in after.items():
        if pid == os.getpid():
            continue
        prev = before.get(pid)
        cpu = io_rate = None
        if prev and prev["started"] == cur["started"]:
            delta = cur["ticks"] - prev["ticks"]
            if delta >= 0:
                cpu = 100.0 * delta / ticks / elapsed
            if cur["io_bytes"] is not None and prev["io_bytes"] is not None:
                d = cur["io_bytes"] - prev["io_bytes"]
                if d >= 0:
                    io_rate = d / elapsed
        cat = category(cur["name"])
        active = ((cpu is not None and cpu >= 10.0)
                  or (io_rate is not None and io_rate >= 1024 * 1024))
        rows.append({
            "name": cur["name"], "category": cat, "cpu_pct_one_core": cpu,
            "memory_mb": cur["memory_mb"], "io_bytes_per_sec": io_rate,
            "activity": "high_observed_consumption" if active else
                        ("unknown" if cpu is None else "no_high_cpu_or_io_observed"),
        })

    def top(key: str) -> list[dict[str, Any]]:
        return sorted((r for r in rows if r[key] is not None),
                      key=lambda r: r[key], reverse=True)[:10]

    return {
        "available": True, "sample_seconds": elapsed,
        "cpu_unit": "percent of one logical CPU",
        "diagnostic_thresholds": {"cpu_pct_one_core": 10.0, "io_bytes_per_sec": 1048576},
        "top_cpu": top("cpu_pct_one_core"),
        "top_memory": top("memory_mb"),
        "top_io": [r for r in top("io_bytes_per_sec") if r["io_bytes_per_sec"] > 0],
        "categorized": [r for r in rows if r["category"]],
        "high_consumption": [r for r in rows if r["activity"] == "high_observed_consumption"],
        "io_unavailable_processes": sum(r["io_bytes_per_sec"] is None for r in rows),
        "note": "A presença de um processo não comprova interferência.",
    }


def delta_activity(before: dict[str, Any], after: dict[str, Any]) -> dict[str, Any]:
    elapsed = after["time"] - before["time"]
    swap_in = swap_out = None
    a, b = before["swap"], after["swap"]
    if elapsed > 0 and all(a.get(k) is not None and b.get(k) is not None
                           for k in ("pswpin", "pswpout")):
        di, do = b["pswpin"] - a["pswpin"], b["pswpout"] - a["pswpout"]
        if di >= 0 and do >= 0:
            swap_in, swap_out = di, do
    disks = {}
    for name, cur in after["disks"].items():
        prev = before["disks"].get(name)
        if prev and elapsed > 0:
            changes = {k: cur[k] - prev[k] for k in cur}
            if all(v >= 0 for v in changes.values()):
                disks[name] = {
                    "read_bytes_per_sec": changes["read_sectors"] * 512 / elapsed,
                    "write_bytes_per_sec": changes["write_sectors"] * 512 / elapsed,
                    "busy_pct": min(100.0, changes["io_ms"] / (elapsed * 10)),
                }
    return {
        "elapsed_sec": elapsed,
        "swap_in_pages": swap_in, "swap_out_pages": swap_out,
        "swap_active": None if swap_in is None else bool(swap_in or swap_out),
        "disks": disks if disks else None,
    }


def safe_call(fn: Any, *args: Any, **kwargs: Any) -> dict[str, Any]:
    try:
        return fn(*args, **kwargs)
    except Exception as exc:  # optional host telemetry must not abort diagnostics
        return {"collection_error": type(exc).__name__}


def temperature(host: Host, load: dict[str, Any]) -> dict[str, Any]:
    value = number(load.get("temperature_tctl_c"))
    if value is not None:
        return {"value_c": value, "sensor": "k10temp:Tctl",
                "source": "common.host_load_snapshot", "fallback": False,
                "identified_tctl": True}
    for hw in host.glob("/sys/class/hwmon/hwmon*"):
        if host.read(hw / "name") == "k10temp":
            for label in sorted(hw.glob("temp*_label")):
                if host.read(label) == "Tctl":
                    milli = number(host.read(label.with_name(label.name[:-6] + "_input")))
                    if milli is not None:
                        return {"value_c": milli / 1000, "sensor": "k10temp:Tctl",
                                "source": "sysfs", "fallback": True, "identified_tctl": True}
    readings = load.get("temperatures_c") or {}
    valid = {k: number(v) for k, v in readings.items() if number(v) is not None}
    if valid:
        sensor = max(valid, key=valid.get)
        return {"value_c": valid[sensor], "sensor": sensor, "source": "other_sensor",
                "fallback": True, "identified_tctl": False}
    return {"value_c": None, "sensor": None, "source": None,
            "fallback": False, "identified_tctl": False}


def load_sample(host: Host, sample_seconds: float = 1.0,
                snapshot_fn: Any = None) -> dict[str, Any]:
    before = counters(host)
    load = safe_call(snapshot_fn or host.common.host_load_snapshot)
    remaining = sample_seconds - (time.monotonic() - before["time"])
    if remaining > 0:
        time.sleep(remaining)
    after = counters(host)
    activity = delta_activity(before, after)
    temp = temperature(host, load)

    # Standard-library fallback keeps diagnostics useful in a partial environment.
    loads = [number(load.get(f"loadavg_{n}m")) for n in (1, 5, 15)]
    fallback_load = (host.read("/proc/loadavg") or "").split()
    for i in range(3):
        if loads[i] is None and len(fallback_load) > i:
            loads[i] = number(fallback_load[i])
    return {
        "timestamp_utc": utc(),
        "temperature": temp,
        "load_1m": loads[0], "load_5m": loads[1], "load_15m": loads[2],
        "cpu_busy_pct": number(load.get("cpu_percent_prior")),
        "memory": memory(host),
        "activity": activity,
        "processes": summarize_processes(before["processes"], after["processes"],
                                         activity["elapsed_sec"]),
        "telemetry_errors": {k: "unavailable" for k in load
                             if k.endswith("_error") or k == "collection_error"},
        "_raw": load,
    }


def cpu_inventory(host: Host) -> dict[str, Any]:
    policies = {}
    base = host.glob("/sys/devices/system/cpu/cpufreq/policy*")
    if not base:
        base = [p.parent for p in host.glob("/sys/devices/system/cpu/cpu[0-9]*/cpufreq/scaling_governor")]
    for p in base:
        name = p.name if p.name.startswith("policy") else p.parent.name
        policies[name] = {
            "driver": host.read(p / "scaling_driver"),
            "governor": host.read(p / "scaling_governor"),
            "energy_performance_preference": host.read(p / "energy_performance_preference"),
            "scaling_min_khz": integer(host.read(p / "scaling_min_freq")),
            "scaling_max_khz": integer(host.read(p / "scaling_max_freq")),
            "hardware_min_khz": integer(host.read(p / "cpuinfo_min_freq")),
            "hardware_max_khz": integer(host.read(p / "cpuinfo_max_freq")),
            "observed_khz": integer(host.read(p / "scaling_cur_freq")),
        }

    def unique(key: str) -> list[str] | None:
        values = sorted({v[key] for v in policies.values() if v[key] is not None})
        return values or None

    boost_value = host.read("/sys/devices/system/cpu/cpufreq/boost")
    intel = host.read("/sys/devices/system/cpu/intel_pstate/no_turbo")
    boost = (f"cpufreq_boost={boost_value}" if boost_value is not None else
             f"intel_no_turbo={intel}" if intel is not None else None)
    throttle = {}
    for p in host.glob("/sys/devices/system/cpu/cpu[0-9]*/thermal_throttle/*"):
        if p.name in ("core_throttle_count", "package_throttle_count",
                      "core_throttle_total_time_ms", "package_throttle_total_time_ms"):
            throttle[f"{p.parent.parent.name}.{p.name}"] = integer(host.read(p))
    cooling = []
    for p in host.glob("/sys/class/thermal/cooling_device*"):
        typ = host.read(p / "type")
        if typ:
            cooling.append({"type": typ, "current_state": integer(host.read(p / "cur_state")),
                            "max_state": integer(host.read(p / "max_state"))})
    freq = safe_call(host.common.cpu_freq_snapshot)
    hints = safe_call(host.common.thermal_throttling_hints)
    # Do not persist exception strings from shared collectors.
    freq = {k: v for k, v in freq.items() if k not in ("error", "collection_error")}
    if "collection_error" in hints:
        hints = {"available": False}
    return {
        "scaling_driver": unique("driver"), "governors": unique("governor"),
        "energy_performance_preference": unique("energy_performance_preference"),
        "boost": boost,
        "amd_pstate": host.read("/sys/devices/system/cpu/amd_pstate/status"),
        "policies": policies, "frequency": freq,
        "throttling": {"counters": throttle or None, "cooling_devices": cooling,
                       "hints": hints,
                       "note": "Contadores acumulados e zonas de energia não comprovam throttling atual."},
    }


def power_inventory(host: Host) -> dict[str, Any]:
    supplies = []
    battery = False
    external = []
    for p in host.glob("/sys/class/power_supply/*"):
        typ = host.read(p / "type")
        scope = host.read(p / "scope")
        if scope == "Device":
            continue
        online = host.read(p / "online")
        supplies.append({"type": typ, "online": online == "1" if online in ("0", "1") else None})
        if typ == "Battery":
            battery = True
        elif typ in ("Mains", "USB", "USB_C", "USB_PD", "USB_PD_DRP"):
            external.append(online)
    if any(v == "1" for v in external):
        ac = True
    elif external and all(v == "0" for v in external):
        ac = False
    else:
        ac = None
    chassis = integer(host.read("/sys/class/dmi/id/chassis_type"))
    laptop = battery or chassis in (8, 9, 10, 11, 14, 30, 31, 32)
    desktop = not laptop and (chassis in (3, 4, 5, 6, 7, 13, 15, 16, 17, 23, 35, 36))
    return {"ac_power": ac, "laptop": laptop, "desktop": desktop, "supplies": supplies}


def services(host: Host, units: tuple[str, ...]) -> dict[str, Any] | None:
    out = host.run(["systemctl", "show", "--property=Id,LoadState,ActiveState,SubState", *units])
    if out is None:
        return None
    result = {}
    for block in out.split("\n\n"):
        data = key_values(block, "=")
        if data.get("Id"):
            result[data["Id"]] = {
                "available": data.get("LoadState") == "loaded",
                "active": data.get("ActiveState"), "substate": data.get("SubState"),
            }
    return result


def package_locks(host: Host) -> list[str] | None:
    locks = host.read("/proc/locks")
    if locks is None:
        return None
    held = []
    for path in PACKAGE_LOCKS:
        try:
            st = host.p(path).stat()
        except FileNotFoundError:
            continue
        except OSError:
            return None
        for line in locks.splitlines():
            for token in line.split():
                m = re.fullmatch(r"([0-9a-fA-F]+):([0-9a-fA-F]+):(\d+)", token)
                if m and (int(m.group(1), 16), int(m.group(2), 16), int(m.group(3))) == (
                        os.major(st.st_dev), os.minor(st.st_dev), st.st_ino):
                    held.append(path)
    return sorted(set(held))


def template(fields: dict[str, str]) -> str:
    return "{" + ",".join(
        json.dumps(k) + ":{{json " + v + "}}" for k, v in fields.items()
    ) + "}"


def published_ports(text: str | None) -> list[int]:
    ports: set[int] = set()
    for part in (text or "").split(","):
        if "->" not in part:
            continue
        left = part.split("->", 1)[0].strip()
        m = re.search(r":(\d+)(?:-(\d+))?$", left)
        if m:
            start = int(m.group(1))
            end = int(m.group(2) or start)
            if 0 < start <= end <= 65535:
                ports.update(range(start, end + 1))
    return sorted(ports)


def docker_locality(host: Host, context: str | None, info: Any) -> dict[str, Any]:
    """Classify the effective Docker endpoint without retaining connection details."""
    env_host = os.environ.get("DOCKER_HOST") or ""
    env_context = os.environ.get("DOCKER_CONTEXT") or ""
    selection = "DOCKER_CONTEXT" if env_context else "DOCKER_HOST" if env_host else "context"
    selected = env_context or context
    differences: list[str] = []
    ambiguous: list[str] = []
    reasons: list[str] = []

    def inspect(name: str | None) -> str | None:
        if not name:
            return None
        return host.run(["docker", "context", "inspect", "--format",
                         "{{.Endpoints.docker.Host}}", name])

    if env_context:
        endpoint = inspect(env_context)
        if context != env_context:
            ambiguous.append("docker_context_differs_from_active_context")
        if env_host:
            if endpoint != env_host:
                ambiguous.append("docker_host_and_docker_context_conflict")
            else:
                differences.append("both_docker_environment_variables_set")
    elif env_host:
        endpoint = env_host
        context_endpoint = inspect(context)
        if context_endpoint != env_host:
            differences.append("docker_host_overrides_context")
    else:
        endpoint = inspect(selected)

    transport = "unknown"
    socket_path = None
    if isinstance(endpoint, str) and endpoint:
        try:
            parsed = urlsplit(endpoint)
            scheme = parsed.scheme.lower()
            if scheme == "unix":
                transport = "unix"
                if (parsed.netloc or not parsed.path.startswith("/")
                        or parsed.query or parsed.fragment):
                    ambiguous.append("unrecognized_unix_endpoint")
                else:
                    socket_path = parsed.path
            elif scheme in ("ssh", "tcp", "http", "https"):
                transport = scheme
            else:
                reasons.append("unsupported_endpoint_transport")
        except ValueError:
            reasons.append("invalid_endpoint")
    else:
        reasons.append("endpoint_or_context_unavailable")

    result: dict[str, Any] = {
        "status": "unknown", "evidence_level": "none", "transport": transport,
        "selection": selection,
        "docker_host_set": bool(env_host), "docker_context_set": bool(env_context),
        "configuration_differences": differences,
        "comparisons": {}, "reasons": reasons,
        "note": "A identificação correlaciona transporte e metadados; não constitui atestação criptográfica do daemon.",
    }
    available = isinstance(info, dict)
    if transport in ("ssh", "tcp", "http", "https"):
        loopback = False
        if transport != "ssh":
            try:
                hostname = urlsplit(endpoint).hostname or ""
                loopback = hostname == "localhost"
                try:
                    loopback = loopback or ipaddress.ip_address(hostname).is_loopback
                except ValueError:
                    pass
            except ValueError:
                pass
        result["evidence_level"] = "transport_only"
        if loopback:
            reasons.append("loopback_tcp_does_not_establish_same_host")
        else:
            result["status"] = "remote"
            reasons.append("remote_endpoint_transport")
        if not available:
            reasons.append("docker_daemon_unavailable")
        reasons.extend(ambiguous)
        return result

    if not available:
        reasons.append("docker_daemon_unavailable")
    if transport != "unix" or socket_path is None:
        reasons.extend(ambiguous)
        return result

    result["evidence_level"] = "transport_only"
    local_socket = host.p(socket_path)
    try:
        is_socket = stat.S_ISSOCK(local_socket.stat().st_mode)
    except OSError:
        is_socket = False
    comparisons = result["comparisons"]
    comparisons["unix_socket_present"] = is_socket
    if not is_socket:
        reasons.append("local_unix_socket_unavailable")

    unix_table = host.read("/proc/net/unix")
    if unix_table is not None:
        paths = {socket_path}
        try:
            resolved = local_socket.resolve()
            if host.system == Path("/"):
                paths.add(str(resolved))
        except (OSError, RuntimeError):
            pass
        listed = False
        for line in unix_table.splitlines()[1:]:
            parts = line.split(None, 7)
            if len(parts) == 8 and parts[7] in paths:
                listed = True
                break
        result["unix_socket_listed_in_proc"] = listed

    different = False
    incomplete = False
    if available:
        def architecture(value: Any) -> Any:
            if not isinstance(value, str):
                return value
            return {"amd64": "x86_64", "arm64": "aarch64"}.get(value.lower(), value.lower())

        pairs = {
            "kernel": (info.get("kernel_version"), platform.release()),
            "architecture": (architecture(info.get("architecture")),
                             architecture(platform.machine())),
            "hostname": (info.get("name"), platform.node()),
            "os_type": (info.get("os_type"), platform.system().lower()),
        }
        for name, (daemon, local) in pairs.items():
            if not daemon or not local:
                comparisons[name] = None
                incomplete = True
                reasons.append(f"{name}_evidence_unavailable")
            else:
                comparisons[name] = daemon == local
                if daemon != local:
                    different = True
                    reasons.append(f"{name}_differs_between_host_and_daemon")
        operating = str(info.get("operating_system") or "").lower()
        daemon_name = str(info.get("name") or "").lower()
        if "docker desktop" in operating or daemon_name == "docker-desktop":
            different = True
            reasons.append("docker_desktop_uses_separate_environment")

    reasons.extend(ambiguous)
    if different:
        result["status"] = "different"
        result["evidence_level"] = "transport_and_daemon_metadata"
    elif is_socket and available and not incomplete and not ambiguous:
        result["status"] = "local"
        result["evidence_level"] = "transport_and_daemon_metadata"
    return result


def docker_inventory(host: Host, image: str, ports: list[int]) -> dict[str, Any]:
    context = host.run(["docker", "context", "show"])
    version = host.json_cmd(["docker", "version", "--format",
                             '{"client":{{if .Client}}{{json .Client.Version}}{{else}}null{{end}},'
                             '"server":{{if .Server}}{{json .Server.Version}}{{else}}null{{end}}}'])
    # Essential fields establish daemon availability, storage and locality.
    info = host.json_cmd(["docker", "info", "--format", template({
        "server_version": ".ServerVersion", "root_dir": ".DockerRootDir",
        "security": ".SecurityOptions",
        "kernel_version": ".KernelVersion", "os_type": ".OSType",
        "operating_system": ".OperatingSystem", "architecture": ".Architecture",
        "name": ".Name",
    })])
    optional_fields = {
        "cgroup_version": ".CgroupVersion", "cgroup_driver": ".CgroupDriver",
        "storage_driver": ".Driver", "logging_driver": ".LoggingDriver",
        "cpus": ".NCPU", "memory_bytes": ".MemTotal",
        "default_runtime": ".DefaultRuntime",
        "memory_limit": ".MemoryLimit", "swap_limit": ".SwapLimit",
        "cpu_cfs_quota": ".CPUCfsQuota", "pids_limit": ".PidsLimit",
    }
    optional_status: dict[str, str] = {}
    if isinstance(info, dict):
        info = dict(info)
        optional = host.json_cmd(["docker", "info", "--format", template(optional_fields)])
        if not isinstance(optional, dict):
            # Isolate unsupported fields without discarding the essential inventory.
            optional = {}
            for key, field in optional_fields.items():
                single = host.json_cmd(["docker", "info", "--format", template({key: field})])
                if isinstance(single, dict) and key in single:
                    optional[key] = single[key]
        for key in optional_fields:
            value = optional.get(key)
            info[key] = value
            optional_status[key] = "unavailable" if value is None else "available"
    result: dict[str, Any] = {
        "available": isinstance(info, dict), "context": context,
        "client_version": version.get("client") if isinstance(version, dict) else None,
        "server_version": None, "image_tag": image, "image_status": "unavailable",
        "image_id": None, "image_digest": None, "image_digests": None,
        "containers": None, "storage": filesystem(host, None),
        "mode": None, "cgroup_version": None, "storage_driver": None, "logging_driver": None,
    }
    locality = docker_locality(host, context, info)
    result["locality"] = locality
    result["daemon_local"] = (
        True if locality["status"] == "local" else
        False if locality["status"] in ("remote", "different") else None)
    if isinstance(context, str) and ("://" in context or "@" in context):
        result["context"] = "<redacted>"
    if not isinstance(info, dict):
        return result

    security = info.get("security") or []
    result.update({
        "server_version": info.get("server_version"),
        "mode": "rootless" if any("rootless" in str(s) for s in security) else "rootful",
        "cgroup_version": info.get("cgroup_version"),
        "cgroup_driver": info.get("cgroup_driver"),
        "storage_driver": info.get("storage_driver"),
        "logging_driver": info.get("logging_driver"),
        "resources": {k: info.get(k) for k in (
            "cpus", "memory_bytes", "default_runtime",
            "memory_limit", "swap_limit", "cpu_cfs_quota", "pids_limit")},
        "optional_fields_status": optional_status,
    })

    root_dir = info.get("root_dir")
    if result["daemon_local"] and isinstance(root_dir, str) and host.p(root_dir).exists():
        result["storage"] = filesystem(host, host.p(root_dir))

    img = host.json_cmd(["docker", "image", "inspect", "--format", template({
        "id": ".Id", "digests": ".RepoDigests", "architecture": ".Architecture",
        "os": ".Os", "size": ".Size", "created": ".Created",
        "revision": '(index .Config.Labels "org.opencontainers.image.revision")',
    }), image])
    if not isinstance(img, dict):
        # Older images may have null labels; retry without the optional label.
        img = host.json_cmd(["docker", "image", "inspect", "--format", template({
            "id": ".Id", "digests": ".RepoDigests", "architecture": ".Architecture",
            "os": ".Os", "size": ".Size", "created": ".Created",
        }), image])
    if isinstance(img, dict) and img.get("id"):
        digests = img.get("digests") or []
        result.update({
            "image_status": "present", "image_id": img["id"],
            "image_digests": digests, "image_digest": digests[0] if digests else None,
            "image_metadata": {k: img.get(k) for k in ("architecture", "os", "size", "created", "revision")},
        })
    else:
        # Distinguish absence from a failed inspection using a read-only image listing.
        listed = host.run(["docker", "ps", "--format", "{{.ID}}"])
        result["image_status"] = "missing" if listed is not None else "unavailable"

    out = host.run(["docker", "ps", "--format", template({
        "name": ".Names", "image": ".Image", "ports": ".Ports", "state": ".State",
    })])
    if out is None:
        result["containers"] = None
    else:
        containers = []
        try:
            for line in out.splitlines():
                if not line.strip():
                    continue
                item = json.loads(line)
                published = published_ports(item.get("ports"))
                conflicts = sorted(set(published) & set(ports))
                name, cimage = str(item.get("name") or ""), str(item.get("image") or "")
                related = name.lower().startswith("sas-") or "sas-agent" in cimage.lower()
                containers.append({
                    "name": name, "image": cimage, "state": item.get("state"),
                    "published_ports": published, "conflicting_ports": conflicts,
                    "potentially_conflicting": bool(conflicts or related),
                })
            result["containers"] = containers
        except (ValueError, AttributeError):
            result["containers"] = None
    return result


def listening_ports(host: Host) -> set[int] | None:
    found: set[int] = set()
    available = False
    for path in ("/proc/net/tcp", "/proc/net/tcp6"):
        text = host.read(path)
        if text is None:
            continue
        available = True
        for line in text.splitlines()[1:]:
            parts = line.split()
            if len(parts) >= 4 and parts[3] == "0A":
                try:
                    found.add(int(parts[1].rsplit(":", 1)[1], 16))
                except (IndexError, ValueError):
                    return None
    return found if available else None


def git_inventory(host: Host) -> dict[str, Any]:
    # Shared snapshot is retained only for commit and branch-independent provenance.
    previous = os.environ.get("GIT_OPTIONAL_LOCKS")
    os.environ["GIT_OPTIONAL_LOCKS"] = "0"
    try:
        shared = safe_call(host.common.git_snapshot, host.repo)
    finally:
        if previous is None:
            os.environ.pop("GIT_OPTIONAL_LOCKS", None)
        else:
            os.environ["GIT_OPTIONAL_LOCKS"] = previous

    commit = shared.get("commit")
    branch = host.run(["git", "branch", "--show-current"])
    status = host.run(["git", "status", "--porcelain=v1", "-z", "--untracked-files=all"])
    staged, unstaged, untracked = [], [], []
    if status is not None:
        entries = iter(status.split("\0"))
        for entry in entries:
            if len(entry) < 4:
                continue
            xy, name = entry[:2], entry[3:]
            if xy == "??":
                untracked.append(name)
            elif xy != "!!":
                if xy[0] != " ":
                    staged.append(name)
                if xy[1] != " ":
                    unstaged.append(name)
                if "R" in xy or "C" in xy:
                    next(entries, None)

    def hashes(paths: Any) -> dict[str, str | None]:
        return {rel: host.digest(host.repo / rel) for rel in paths}

    dependency_versions = {}
    for rel in DEPENDENCY_FILES:
        path = host.repo / rel
        blob = None
        if commit:
            listing = host.run(["git", "ls-tree", "-z", "HEAD", "--", rel])
            if listing and "\t" in listing:
                blob = listing.split("\t", 1)[0].split()[-1]
        dependency_versions[rel] = {
            "sha256": host.digest(path), "git_blob_at_head": blob,
            "changed_from_head": None,
        }
        if path.is_file():
            try:
                content = path.read_bytes()
                # Git object format is normally SHA-1; support SHA-256 repositories too.
                algorithm = "sha256" if blob and len(blob) == 64 else "sha1"
                current_blob = hashlib.new(algorithm, b"blob " + str(len(content)).encode() + b"\0" + content).hexdigest()
                dependency_versions[rel]["changed_from_head"] = current_blob != blob
            except OSError:
                pass

    other = [p for p in untracked if p not in KNOWN_UNTRACKED]
    relevant_other = [
        p for p in other
        if p.split("/", 1)[0] in set(PRODUCTION) | {"benchmarks", "scripts", "analysis", "tests"}
    ]
    production_files = host.run(["git", "ls-files", "-z", "--", *PRODUCTION])
    production = {}
    if production_files is not None:
        for rel in production_files.split("\0"):
            if rel:
                production[rel] = host.digest(host.repo / rel)

    return {
        "available": status is not None and bool(commit),
        "commit": commit, "branch": branch or ("detached" if commit else None),
        "staged": sorted(staged) if status is not None else None,
        "unstaged": sorted(unstaged) if status is not None else None,
        "tracked_changes": sorted(set(staged) | set(unstaged)) if status is not None else None,
        "untracked_count": len(untracked) if status is not None else None,
        "known_historical_archives_untracked": sorted(set(untracked) & set(KNOWN_UNTRACKED)),
        "other_untracked_count": len(other) if status is not None else None,
        "other_untracked_experimental_count": len(relevant_other) if status is not None else None,
        "script_sha256": hashes(SCRIPTS), "profile_sha256": hashes(PROFILES),
        "dependency_files": dependency_versions,
        "production_sha256": production if production_files is not None else None,
    }


def python_inventory(host: Host, interpreter: str) -> dict[str, Any]:
    resolved = shutil.which(interpreter) if "/" not in interpreter else interpreter
    data = None
    if resolved and os.path.isfile(resolved) and os.access(resolved, os.X_OK):
        data = host.json_cmd([resolved, "-B", "-c", PYTHON_PROBE, json.dumps(list(PACKAGES))])
    if not isinstance(data, dict):
        return {"available": False, "executable": interpreter, "version": None,
                "packages": {p: None for p in PACKAGES}, "scope": "host"}
    data["available"] = True
    data["scope"] = "host"
    prefix = data.get("prefix")
    cfg = host.read(Path(prefix) / "pyvenv.cfg") if isinstance(prefix, str) else None
    values = key_values(cfg, "=")
    data["virtual_environment_version"] = (
        values.get("version") or values.get("version_info") or
        (data.get("version") if data.get("virtual_environment") else None)
    )
    return data


def collect(host: Host, *, out_root: Path, image: str, interpreter: str,
            ports: list[int], certs: Path | None) -> dict[str, Any]:
    started = utc()
    errors: dict[str, str] = {}

    def section(name: str, fn: Any, default: Any = None) -> Any:
        try:
            return fn()
        except Exception as exc:
            errors[name] = type(exc).__name__
            return {} if default is None else default

    cpuinfo = host.read("/proc/cpuinfo") or ""
    cores = set()
    model = microcode = None
    for block in cpuinfo.split("\n\n"):
        data = key_values(block)
        model = model or data.get("model name") or data.get("Hardware")
        microcode = microcode or data.get("microcode")
        if "core id" in data:
            cores.add((data.get("physical id", "0"), data["core id"]))
    logical = len(re.findall(r"^processor\s*:", cpuinfo, re.M)) or None
    smt = host.read("/sys/devices/system/cpu/smt/active")
    dmi = "/sys/class/dmi/id/"
    product_version = host.read(dmi + "product_version")
    product_name = host.read(dmi + "product_name")
    # Lenovo stores the commercial model in product_version.
    model_name = product_version if product_version and "thinkpad" in product_version.lower() else product_name

    storage = host.json_cmd(["lsblk", "--json", "--bytes", "--output",
                             "NAME,TYPE,SIZE,ROTA,TRAN,FSTYPE,MOUNTPOINT"])
    campaign_fs = filesystem(host, out_root)
    repo_fs = filesystem(host, host.repo)
    mem = memory(host)
    hardware = {
        "manufacturer": host.read(dmi + "sys_vendor"),
        "model": model_name, "product_name": product_name,
        "cpu_model": model, "architecture": platform.machine(),
        "physical_cores": len(cores) or None, "logical_cpus": logical,
        "smt_active": smt == "1" if smt in ("0", "1") else None,
        "memory_total_mb": mem["total_mb"], "memory_available_mb": mem["available_mb"],
        "storage": storage.get("blockdevices") if isinstance(storage, dict) else None,
        "filesystem": campaign_fs.get("type"),
        "campaign_filesystem": campaign_fs, "repository_filesystem": repo_fs,
        "virtualization": host.run(["systemd-detect-virt"]),
        "bios_version": host.read(dmi + "bios_version"), "microcode": microcode,
    }
    release = {k: v.strip('"') for k, v in key_values(host.read("/etc/os-release"), "=").items()}
    power = section("power", lambda: power_inventory(host))
    uptime = (host.read("/proc/uptime") or "").split()
    ntp = host.run(["timedatectl", "show", "-p", "NTPSynchronized", "--value"])
    operating = {
        "distribution": release.get("PRETTY_NAME"), "version": release.get("VERSION_ID"),
        "kernel": platform.release(), "architecture": platform.machine(),
        "uptime_sec": number(uptime[0]) if uptime else None,
        "clock_synchronized": True if ntp == "yes" else False if ntp == "no" else None,
        **power,
        "power_profile": host.run(["powerprofilesctl", "get"]),
        "platform_profile": host.read("/sys/firmware/acpi/platform_profile"),
        "power_services": services(host, POWER_UNITS),
    }
    cpu = section("cpu", lambda: cpu_inventory(host))
    py = section("python", lambda: python_inventory(host, interpreter))
    docker = section("docker", lambda: docker_inventory(host, image, ports))
    git = section("git", lambda: git_inventory(host))

    sample = section("activity", lambda: load_sample(host))
    sample.pop("_raw", None)
    pressure = {}
    for resource in ("cpu", "memory", "io"):
        text = host.read(f"/proc/pressure/{resource}")
        if text is None:
            pressure[resource] = None
            continue
        parsed = {}
        for line in text.splitlines():
            parts = line.split()
            if parts:
                parsed[parts[0]] = {
                    k: number(v) for k, v in (p.split("=", 1) for p in parts[1:] if "=" in p)
                }
        pressure[resource] = parsed

    listening = listening_ports(host)
    docker_ports = {
        p for c in (docker.get("containers") or []) for p in c.get("published_ports", [])
    }
    conflicts = sorted(set(ports) & ((listening or set()) | docker_ports))
    port_info = {
        "checked": ports, "available": listening is not None,
        "conflicts": conflicts, "method": "passive /proc/net/tcp, tcp6 and docker ps",
    }
    cert_status = certificate_inventory(certs)
    fixture = host.repo / "tests/test_tls_persistent_revocation.py"
    cert_status["temporary_pki_fixture_available"] = fixture.is_file() and os.access(fixture, os.R_OK)
    return {
        "started_utc": started, "finished_utc": utc(),
        "hardware": hardware, "os": operating, "cpu": cpu, "python": py,
        "docker": docker, "git": git,
        "docker_internal_environment": {
            "status": "not_inspected",
            "reason": "A auditoria não inicia contêineres; dependências internas da imagem são distintas das do host.",
        },
        "interference": {
            **sample, "pressure": pressure, "ports": port_info,
            "update_services": services(host, UPDATE_UNITS),
            "package_locks": package_locks(host),
        },
        "certificates": cert_status,
        "observed": {
            "temperature_tctl_c": get(sample, "temperature.value_c")
            if get(sample, "temperature.identified_tctl") else None,
            "load_1m": sample.get("load_1m"),
            "cpu_busy_pct": sample.get("cpu_busy_pct"),
            "available_memory_mb": get(sample, "memory.available_mb"),
            "frequency_mhz_mean": get(cpu, "frequency.freq_mhz_mean"),
            "swap_activity": get(sample, "activity.swap_active"),
            "disk_free_gib": repo_fs.get("free_gib"),
        },
        "collection_errors": errors,
    }


# ---------------------------------------------------------------------------
# Comparison and frozen-campaign integrity
# ---------------------------------------------------------------------------

RECOMMENDATIONS = {
    "cpu.governors": "Verifique manualmente o governor de todas as CPUs e documente a divergência antes da campanha.",
    "cpu.boost": "Verifique manualmente o estado de boost/turbo e documente qualquer divergência.",
    "os.power_profile": "Verifique manualmente o perfil energético do sistema, separadamente do governor da CPU.",
    "docker.image_id": "Compare os IDs e os hashes da produção; documente a imagem escolhida e congele-a para a nova campanha.",
    "docker.image_digest": "Registre o digest da imagem e avalie a equivalência da produção por hashes.",
    "git.commit": "Registre o commit atual e verifique a equivalência da produção por hashes.",
}


def comparison_row(campaign: str, field: str, historical: Any, source: Any,
                   current: Any, *, transient: bool = False) -> dict[str, Any]:
    severity = "informational"
    recommendation = ""
    if transient:
        state = "incomparable"
        reason = "Observação instantânea; a admissão utiliza limites, sem exigir igualdade com o valor histórico."
    elif missing(historical):
        state = "unavailable_historical"
        reason = "Informação não registrada nas evidências históricas desta campanha."
    elif missing(current):
        state = "unavailable_current"
        severity = "warning"
        reason = "Informação atual indisponível; a equivalência não pôde ser verificada."
        recommendation = f"Verifique a disponibilidade de {field} e documente a limitação."
    else:
        equal = historical == current
        if field == "hardware.model":
            equal = normalized_model(historical) == normalized_model(current)
        if equal:
            state = "match"
            reason = "Valores equivalentes."
        else:
            state = "different"
            severity = "warning"
            reason = "Diferença em relação à campanha histórica; afeta a comparabilidade, sem bloquear automaticamente a execução."
            recommendation = RECOMMENDATIONS.get(
                field, f"Avalie e documente a diferença em {field} antes de comparar os resultados.")
            if field == "python.version":
                h, c = str(historical).split("."), str(current).split(".")
                if len(h) >= 2 and h[:2] == c[:2]:
                    reason = "Atualização de patch do Python; registrar para avaliação de comparabilidade."
            if field == "git.commit" or field.startswith(("files.scripts/", "files.benchmarks/load/")):
                severity = "informational"
    return {
        "campaign": campaign, "field": field, "historical": historical,
        "historical_source": source, "current": current, "state": state,
        "severity": severity, "reason": reason, "recommendation": recommendation,
    }


def git_blob_hash(path: Path, length: int = 40) -> str | None:
    try:
        content = path.read_bytes()
    except OSError:
        return None
    algorithm = "sha256" if length == 64 else "sha1"
    return hashlib.new(algorithm, b"blob " + str(len(content)).encode() + b"\0" + content).hexdigest()


def compare(host: Host, baseline: dict[str, Any], current: dict[str, Any]) -> dict[str, Any]:
    rows = []
    equivalence = {}
    for campaign, entry in baseline["campaigns"].items():
        for field, ref in entry["fields"].items():
            value = get(current, field)
            row = comparison_row(campaign, field, ref.get("value"), ref.get("source"),
                                 value, transient=field in TRANSIENT)
            observations = ref.get("observations") or []
            distinct = []
            for obs in observations:
                v = obs["value"]
                if field == "hardware.model":
                    v = normalized_model(v)
                if v not in distinct:
                    distinct.append(v)
            if not field in TRANSIENT and len(distinct) > 1:
                row.update(state="incomparable", severity="warning",
                           reason="As fontes da mesma campanha histórica registram valores diferentes.",
                           recommendation="Revise as fontes históricas preservadas no registro de referência.")
            if field == "cpu.amd_pstate" and value is None:
                model = str(get(current, "hardware.cpu_model") or "")
                if model and "amd" not in model.lower():
                    row.update(state="not_applicable", severity="informational",
                               reason="AMD P-State não se aplica ao processador identificado.",
                               recommendation="")
            if field == "docker.image_digest" and not missing(ref.get("value")):
                digests = get(current, "docker.image_digests") or []
                if ref["value"] in digests and row["state"] == "different":
                    row.update(state="match", severity="informational",
                               current=ref["value"], reason="Digest histórico presente entre os digests atuais.",
                               recommendation="")
            rows.append(row)

        git = current.get("git") or {}
        for rel, ref in sorted(entry["files"].items()):
            path = host.repo / rel
            value = host.digest(path) if within(path, host.repo) else None
            rows.append(comparison_row(campaign, f"files.{rel}", ref["value"], ref["source"], value))

        tree = entry.get("production_tree")
        commit = historical_field(entry, "git.commit")
        changed = None
        if isinstance(tree, dict) and git.get("production_sha256") is not None:
            now = set(git["production_sha256"])
            changed = sorted(
                rel for rel in set(tree) | now
                if rel not in tree or rel not in now
                or git_blob_hash(host.repo / rel, len(tree[rel])) != tree[rel]
            )
        source_equal = None if changed is None else not changed
        rows.append(comparison_row(
            campaign, "production.source_tree",
            "recorded" if isinstance(tree, dict) else None,
            f"git:{commit}" if isinstance(tree, dict) and not missing(commit) else None,
            None if changed is None else ("recorded" if not changed else {"changed_files": changed}),
        ))
        historical_image = historical_field(entry, "docker.image_id")
        current_image = get(current, "docker.image_id")
        same_image = (historical_image == current_image
                      if historical_image and current_image else None)
        historical_tag = get(entry, "configuration.image_tag.value")
        current_tag = get(current, "docker.image_tag")
        same_tag = (historical_tag == current_tag
                    if not missing(historical_tag) and not missing(current_tag) else None)
        if same_image is True:
            image_comparison = (
                "same_tag_same_image" if same_tag is True else
                "different_tags_same_image" if same_tag is False else "same_image_tag_unavailable"
            )
        elif same_image is False:
            image_comparison = "different_image_ids"
        else:
            image_comparison = "unavailable"
        equivalence[campaign] = {
            "historical_image_tag": historical_tag,
            "current_image_tag": current_tag,
            "historical_image_id": historical_image,
            "current_image_id": current_image,
            "image_tag_equivalent": same_tag,
            "image_comparison": image_comparison,
            "historical_commit": commit,
            "production_source_equivalent": source_equal,
            "changed_production_files": changed,
            "image_id_equivalent": same_image,
            "historical_image_files": entry.get("image_files", {}),
            "image_content_assessment": (
                "same_immutable_image_id" if same_image is True else
                "not_verified_without_starting_container" if same_image is False else "unavailable"
            ),
            "note": "A equivalência dos arquivos do repositório não comprova, isoladamente, o conteúdo de uma imagem diferente.",
        }

    differences = [r for r in rows if r["state"] == "different"]
    incomplete = [r for r in rows if r["state"] in
                  ("unavailable_historical", "unavailable_current", "incomparable")
                  and r["field"] not in TRANSIENT]
    if not baseline["campaigns"]:
        status = "unavailable"
    elif differences:
        status = "differences_documented"
    elif incomplete:
        status = "incomplete_reference_or_inventory"
    else:
        status = "equivalent"
    return {"status": status, "rows": rows, "production_equivalence": equivalence,
            "difference_count": len(differences), "unavailable_count": len(incomplete)}


PLAN_PATHS = {
    "integrated_band_profile": "meta/integrated_band_profile_frozen.json",
    "provisioning_validation": "15_provisioning_validation/plan.json",
    "persistent_mtls_revocation": "16_persistent_mtls_revocation/plan.json",
    "readiness_polling_sensitivity": "17_readiness_polling_sensitivity/plan.json",
}
INTEGRATED_SCRIPTS = (
    "integrated_band_profile_bench.py", "integrated_band_profile_plan.py",
    "integrated_band_profile_evidence.py", "common.py", "lifecycle_decomp_bench.py",
)
PLAN_SCRIPTS = {
    "integrated_band_profile": INTEGRATED_SCRIPTS,
    "provisioning_validation": (
        "benchmarks/load/provisioning_validation.py",
        "benchmarks/load/container_concurrency_bench.py", "benchmarks/load/common.py",
        "analysis/provisioning_selection.py", "analysis/provisioning_validation.py",
    ),
    "persistent_mtls_revocation": (
        "benchmarks/load/persistent_mtls_revocation_bench.py",
        "benchmarks/load/common.py", "benchmarks/load/cert_matrix_bench.py",
        "benchmarks/load/tls_mtls_overhead_bench.py",
        "benchmarks/load/provisioning_validation.py",
        "tests/test_tls_persistent_revocation.py",
        "scripts/evaluate.sh", "scripts/lib/run_campaign.sh",
        "main.py", "database.py", "models/models.py", "domain/band_profile.py",
        "services/mtls_auth.py", "services/pal_service.py",
        "services/authorization_service.py", "services/heartbeat_service.py",
        "services/grant_service.py", "services/grant_validation.py",
        "services/registration_service.py", "services/spectrum_inquiry_service.py",
        "routes/sas_sas_routes.py", "routes/admin_routes.py", "routes/cbsd_routes.py",
    ),
    "readiness_polling_sensitivity": (
        "benchmarks/load/readiness_polling_sensitivity.py", "benchmarks/load/common.py",
        "benchmarks/load/unified_coldstart.py", "benchmarks/load/lifecycle_decomp_bench.py",
        "benchmarks/load/provisioning_validation.py", "analysis/statistics.py",
        "analysis/readiness_polling_sensitivity.py", "analysis/provisioning_uncertainty.py",
        "scripts/evaluate.sh", "scripts/lib/run_campaign.sh",
    ),
}
PLAN_FIELDS = {
    "integrated_band_profile": (
        "experiment_id", "configuration", "profiles", "vectors", "schedule",
        "phases", "attribution", "metric_definitions", "resume_policy",
    ),
    "provisioning_validation": (
        "campaign_id", "phase", "expected_image_id", "scenario", "total_devices",
        "population_mode", "k_values", "repeats", "planned_deployments", "base_seed",
        "seed_derivation", "population_sha256_by_block", "load", "thermal_gate",
        "limits", "persistence", "calibration", "script_sha256", "schedule",
    ),
    "persistent_mtls_revocation": (
        "experiment", "commit", "expected_image_id", "repetitions", "scenarios",
        "pal_wait_sec", "timing", "schedule", "script_sha256", "retry_policy",
        "analysis_version", "continuity_windows", "heartbeat_mode",
    ),
    "readiness_polling_sensitivity": (
        "experiment", "seed", "schedule", "warmup", "profile_sha256", "scripts",
        "transport", "persistence", "environment", "thermal_gate", "registration",
        "commit", "image_id", "image_tag", "protocol_sha256", "cert_sha256",
    ),
}
BASE_CERTS = ("ca.cert", "domain_proxy.cert", "domain_proxy.key", "server.cert", "server.key")
PUBLIC_CERTS = ("ca.cert", "domain_proxy.cert", "server.cert", "server-ecc.cert")
ALL_CERTS = (*BASE_CERTS, "server-ecc.cert", "server-ecc.key")
CERTIFICATE_REQUIREMENTS = {
    "integrated_band_profile": {
        "collector_start": [], "freeze": [], "execution": list(BASE_CERTS),
        "optional": ["server-ecc.cert", "server-ecc.key"], "generated_at_runtime": [],
    },
    "provisioning_validation": {
        "collector_start": [], "freeze": [], "execution": list(BASE_CERTS),
        "optional": ["server-ecc.cert", "server-ecc.key"], "generated_at_runtime": [],
    },
    "persistent_mtls_revocation": {
        "collector_start": [], "freeze": [], "execution": [],
        "optional": [],
        "generated_at_runtime": [
            "ca.cert", "server.cert", "server.key", "client.cert", "client.key",
            "control.cert", "control.key", "domain_proxy.cert", "domain_proxy.key",
            "crl/ca.crl.pem",
        ],
    },
    "readiness_polling_sensitivity": {
        "collector_start": [], "freeze": list(PUBLIC_CERTS),
        "execution": [*BASE_CERTS, "server-ecc.cert"],
        "optional": ["server-ecc.key"], "generated_at_runtime": [],
    },
}


def present(path: Path) -> bool:
    return path.exists() or path.is_symlink()


def private_key_path(path: Path) -> bool:
    for candidate in (path, path.resolve()):
        name = candidate.name.lower()
        if name.endswith((".key", ".p12", ".pfx")) or name in ("id_rsa", "id_ed25519", "id_ecdsa"):
            return True
    return False


def public_digest(host: Host, path: Path) -> str | None:
    try:
        if private_key_path(path):
            return None
        return host.digest(path)
    except (OSError, RuntimeError):
        return None


def extract_source(path: Path, names: set[str] | None = None) -> types.ModuleType:
    """Reuse selected producer definitions without importing collector dependencies."""
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    body = tree.body
    if names is not None:
        body = [ast.ImportFrom(module="__future__",
                               names=[ast.alias(name="annotations")], level=0)]
        body += [node for node in tree.body
                 if isinstance(node, ast.FunctionDef) and node.name in names]
        found = {node.name for node in body if isinstance(node, ast.FunctionDef)}
        if found != names:
            raise ValueError("missing producer functions")
    module = types.ModuleType("_experiment_host_audit_" + path.stem)
    module.__file__ = str(path)
    module.__dict__.update({"hashlib": hashlib, "json": json, "random": random})
    previous = sys.modules.get(module.__name__)
    sys.modules[module.__name__] = module
    try:
        compiled = ast.fix_missing_locations(ast.Module(body=body, type_ignores=[]))
        exec(compile(compiled, str(path), "exec"), module.__dict__)
    finally:
        if previous is None:
            sys.modules.pop(module.__name__, None)
        else:
            sys.modules[module.__name__] = previous
    return module


def certificate_inventory(certs: Path | None) -> dict[str, Any]:
    files: dict[str, Any] = {}
    for name in ALL_CERTS:
        exists = False
        readable = False
        status = "missing"
        if certs is not None:
            path = certs / name
            try:
                info = path.stat()
                exists = True
                if not stat.S_ISREG(info.st_mode):
                    status = "not_regular_file"
                elif os.access(path, os.R_OK) and os.access(certs, os.X_OK):
                    readable = True
                    status = "accessible"
                else:
                    status = "unreadable"
            except FileNotFoundError:
                pass
            except OSError:
                status = "inaccessible"
        files[name] = {"exists": exists, "readable": readable, "status": status}
    return {
        "configured": certs is not None,
        "required_files_present": {
            name: bool(certs and files[name]["exists"] and files[name]["status"] != "not_regular_file")
            for name in BASE_CERTS
        },
        "files": files,
        "requirements": copy.deepcopy(CERTIFICATE_REQUIREMENTS),
        "historical_listeners": {
            "rsa": ["server.cert", "server.key", "ca.cert"],
            "ecdsa": ["server-ecc.cert", "server-ecc.key", "ca.cert"],
            "note": "O listener ECDSA inicia somente quando seu certificado e sua chave existem.",
        },
        "note": "Existência e permissão de leitura; a presença dos arquivos não valida a conexão mTLS.",
    }


def frozen_integrity(host: Host, out_root: Path, current: dict[str, Any],
                     explicit: Path | None = None, required: bool = False, *,
                     target: str | None = None, require_target_plan: bool = False,
                     certs: Path | None = None) -> dict[str, Any]:
    protocol = explicit if explicit is not None else out_root / "meta/protocol_frozen.json"
    paths: list[tuple[Path, bool]] = []
    if explicit is not None or present(protocol) or required or require_target_plan:
        paths.append((protocol, True))
    known = {out_root / rel: name for name, rel in PLAN_PATHS.items()}
    for p in known:
        if present(p):
            paths.append((p, False))
    # Include other experimental plan directories without scanning historical evidence.
    if out_root.is_dir():
        try:
            for p in sorted(out_root.glob("*/plan.json")):
                if p.parent.name != "00_host_audit" and all(p != x[0] for x in paths):
                    paths.append((p, False))
        except OSError:
            pass

    checks: list[dict[str, Any]] = []
    hashes: dict[str, Any] = {}
    records: dict[str, Any] = {}
    certificate_checks: list[dict[str, Any]] = []
    git = current.get("git") or {}
    docker = current.get("docker") or {}

    def check(source: str, field: str, expected: Any, actual: Any) -> None:
        ok = expected is not None and actual is not None and expected == actual
        checks.append({"source": source, "field": field, "expected": expected,
                       "current": actual, "passed": ok})

    def truth(source: str, field: str, condition: Any) -> None:
        check(source, field, True, bool(condition))

    def read_record(path: Path) -> dict[str, Any]:
        if private_key_path(path):
            raise ValueError("private key cannot be an audit record")
        data = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            raise ValueError("expected object")
        return data

    if require_target_plan:
        if target not in PLAN_PATHS:
            truth(str(out_root), "target_plan_identified", False)
        else:
            p = out_root / PLAN_PATHS[target]
            truth(str(p), "required_target_plan", present(p))

    if not paths and not checks:
        return {"status": "not_frozen", "phase": "initial_unfrozen", "checks": [],
                "sources_sha256": {}, "records": {}, "certificate_checks": [],
                "note": "A auditoria pode preceder o congelamento; nenhum protocolo foi criado."}

    protocol_data: dict[str, Any] | None = None
    if present(protocol):
        try:
            protocol_data = read_record(protocol)
        except (OSError, ValueError):
            protocol_data = None

    def repo_file(rel: str) -> Path | None:
        if not isinstance(rel, str) or not rel:
            return None
        file = host.repo / rel
        return file if within(file, host.repo) and not private_key_path(file) else None

    def repo_digest(rel: str) -> str | None:
        file = repo_file(rel)
        return public_digest(host, file) if file is not None else None

    def script_mapping(source: str, data: dict[str, Any], campaign: str | None) -> None:
        for key in ("script_sha256", "scripts"):
            mapping = data.get(key)
            if mapping is None:
                continue
            if not isinstance(mapping, dict):
                check(source, key, "mapping", None)
                continue
            for rel, expected in mapping.items():
                candidate = rel
                if campaign == "integrated_band_profile" or (
                        "/" not in rel and (host.repo / "benchmarks/load" / rel).is_file()):
                    if "/" not in rel:
                        candidate = f"benchmarks/load/{rel}"
                file = repo_file(candidate)
                actual = public_digest(host, file) if file is not None else None
                if campaign is None and expected is None and actual is None \
                        and file is not None and not present(file):
                    continue
                check(source, f"file:{candidate}", expected, actual)
                if campaign is not None and protocol_data is not None:
                    general = protocol_data.get("script_sha256")
                    if isinstance(general, dict) and candidate in general:
                        check(source, f"protocol_file:{candidate}", general[candidate], expected)

    def certificate_check(source: str, campaign: str, name: str, expected: Any) -> None:
        if name not in PUBLIC_CERTS:
            truth(source, "public_certificate_reference", False)
            return
        path = certs / name if certs is not None else None
        status = "missing"
        actual = None
        if path is not None and present(path):
            try:
                if private_key_path(path):
                    status = "invalid"
                else:
                    actual = public_digest(host, path)
                    if actual is None:
                        status = "inaccessible"
                    elif not isinstance(expected, str) or actual != expected:
                        status = "mismatch"
                    else:
                        status = "match"
            except (OSError, RuntimeError):
                status = "inaccessible"
        certificate_checks.append({
            "source": source, "target": campaign, "file": name,
            "expected": expected if isinstance(expected, str) else None,
            "current": actual, "status": status,
        })

    def integrated(source: str, data: dict[str, Any], plan: dict[str, Any],
                   hasher: Any, producer: types.ModuleType) -> None:
        config = plan["configuration"]
        profiles = plan["profiles"]
        if not isinstance(config, dict) or not isinstance(profiles, dict):
            raise ValueError("invalid integrated plan")
        keys = {"A", "B", "C", "C_replacement"}
        truth(source, "profiles.keys", set(profiles) == keys)
        refs = config.get("profiles")
        if not isinstance(refs, dict):
            raise ValueError("invalid profile configuration")
        truth(source, "configuration.profiles.keys", set(refs) == keys)
        required_config = (
            "seed", "repeats", "conditions", "order", "image", "base_port",
            "populations", "profiles", "profile_delivery",
        )
        truth(source, "configuration.fields", all(k in config for k in required_config))
        if not all(k in config for k in required_config):
            return
        truth(source, "configuration.seed", type(config["seed"]) is int and config["seed"] >= 0)
        truth(source, "configuration.repeats",
              type(config["repeats"]) is int and config["repeats"] > 0)
        populations = config["populations"]
        truth(source, "configuration.populations",
              isinstance(populations, dict) and set(populations) == {"A", "B", "C"}
              and all(type(v) is int and v > 0 for v in populations.values()))
        conditions = config["conditions"]
        truth(source, "configuration.conditions",
              isinstance(conditions, list) and bool(conditions)
              and all(c in ("selective", "joint") for c in conditions))
        truth(source, "configuration.order", config["order"] in ("randomized", "fixed"))
        truth(source, "configuration.profile_delivery",
              config["profile_delivery"] in ("file", "builtin"))
        if (type(config["seed"]) is int and type(config["repeats"]) is int
                and 0 < config["repeats"] <= 100000 and isinstance(conditions, list)):
            check(source, "schedule_configuration", hasher(producer.build_schedule(config)),
                  hasher(plan["schedule"]))
        check(source, "image_tag", config["image"], docker.get("image_tag"))
        if protocol_data is not None:
            check(source, "protocol.image_tag", protocol_data.get("image_tag"), config["image"])

        domain = extract_source(host.repo / "domain/band_profile.py")
        for key in ("A", "B", "C", "C_replacement"):
            profile = profiles.get(key)
            prefix = f"profiles.{key}"
            fields = ("profile_id", "source", "source_sha256", "normalized_sha256",
                      "synthetic", "delivery", "configuration", "normalized_configuration")
            if not isinstance(profile, dict) or not all(f in profile for f in fields):
                truth(source, prefix + ".structure", False)
                continue
            original = profile["configuration"]
            normalized = profile["normalized_configuration"]
            if not isinstance(original, dict) or not isinstance(normalized, dict):
                truth(source, prefix + ".structure", False)
                continue
            check(source, prefix + ".normalized_sha256", profile["normalized_sha256"],
                  hasher(normalized))
            check(source, prefix + ".normalization", hasher(normalized),
                  hasher(domain.profile_from_mapping(original).to_mapping()))
            check(source, prefix + ".profile_id", profile["profile_id"],
                  str(original.get("profile_id")))
            reference = refs.get(key)
            if not isinstance(reference, str) or not reference.strip():
                truth(source, prefix + ".configuration_reference", False)
                continue
            delivery = profile["delivery"]
            if delivery == "BAND_PROFILE":
                factories = {
                    "cbrs_winnforum": domain.cbrs_winnforum_profile,
                    "br_anatel_privativa": domain.br_anatel_privativa_profile,
                }
                truth(source, prefix + ".delivery",
                      config["profile_delivery"] == "builtin" and reference in factories)
                check(source, prefix + ".source", reference, profile["source"])
                truth(source, prefix + ".source_sha256", profile["source_sha256"] is None)
                if reference in factories:
                    check(source, prefix + ".builtin", hasher(normalized),
                          hasher(factories[reference]().to_mapping()))
            elif delivery == "BAND_PROFILE_FILE":
                builtin = (config["profile_delivery"] == "builtin"
                           and reference in ("cbrs_winnforum", "br_anatel_privativa"))
                truth(source, prefix + ".delivery", not builtin)
                ref = Path(reference).expanduser()
                candidates = [ref] if ref.is_absolute() else [
                    host.repo / ref,
                    host.repo / "benchmarks/profiles" / f"{reference}.json",
                    host.repo / "benchmarks/integrated_profiles" / f"{reference}.json",
                ]
                found = next((p.resolve() for p in candidates if p.is_file()), None)
                check(source, prefix + ".source", profile["source"],
                      str(found) if found is not None else None)
                actual = public_digest(host, found) if found is not None else None
                check(source, prefix + ".source_sha256", profile["source_sha256"], actual)
                if found is not None and actual is not None:
                    content = json.loads(found.read_text(encoding="utf-8"))
                    check(source, prefix + ".configuration", hasher(original), hasher(content))
                    if protocol_data is not None and within(found, host.repo):
                        rel = str(found.relative_to(host.repo))
                        general = protocol_data.get("script_sha256")
                        if isinstance(general, dict) and rel in general:
                            check(source, f"protocol_file:{rel}", general[rel],
                                  profile["source_sha256"])
            else:
                truth(source, prefix + ".delivery", False)

    def execution_manifests(source: str, campaign: str, data: dict[str, Any]) -> None:
        locations = {
            "integrated_band_profile": "14_integrated_band_profile/attempt_*/manifest.json",
            "provisioning_validation": "15_provisioning_validation/container_concurrency_manifest.json",
            "persistent_mtls_revocation": "16_persistent_mtls_revocation/manifest.json",
            "readiness_polling_sensitivity": "17_readiness_polling_sensitivity/manifest.json",
        }
        for path in sorted(out_root.glob(locations[campaign])):
            manifest_source = str(path)
            try:
                manifest = read_record(path)
            except (OSError, ValueError):
                truth(manifest_source, "readable_execution_manifest", False)
                continue
            check(manifest_source, "plan_sha256", data.get("plan_sha256"),
                  manifest.get("plan_sha256"))
            if campaign == "readiness_polling_sensitivity":
                image, commit = manifest.get("image_id"), manifest.get("commit")
            else:
                image = get(manifest, "image.id")
                commit = (manifest.get("commit") if campaign == "integrated_band_profile"
                          else get(manifest, "git.commit"))
            # The integrated band profile collector writes an initial manifest before resolving the image.
            initial = campaign == "integrated_band_profile" and manifest.get("status") in (
                "preparing", "preparation_failed", "failed", "interrupted")
            if image is not None or not initial:
                check(manifest_source, "image_id", image, docker.get("image_id"))
            if commit is not None or not initial:
                check(manifest_source, "commit", commit, git.get("commit"))
            if campaign in ("integrated_band_profile", "provisioning_validation"):
                fingerprint = (get(manifest, "environment.certs_fingerprint")
                               if campaign == "integrated_band_profile"
                               else manifest.get("certs_fingerprint"))
                if fingerprint is not None:
                    certificate_check(manifest_source, campaign, "ca.cert", fingerprint)

    def validate_plan(path: Path, data: dict[str, Any]) -> None:
        source = str(path)
        campaign = known.get(path)
        if campaign is None:
            truth(source, "recognized_frozen_structure", False)
            return
        if campaign == "integrated_band_profile":
            plan = data.get("plan")
            if not isinstance(plan, dict):
                truth(source, "recognized_frozen_structure", False)
                return
            producer_path = host.repo / "benchmarks/load/integrated_band_profile_plan.py"
            producer = extract_source(producer_path, {"canonical_hash", "build_schedule"})
            hasher = producer.canonical_hash
            identity = ("experiment_id", campaign)
            script_key = "scripts"
        else:
            plan = data
            producer_path = host.repo / "benchmarks/load/provisioning_validation.py"
            producer = extract_source(producer_path, {"digest"})
            hasher = producer.digest
            identity = ("campaign_id" if campaign == "provisioning_validation"
                        else "experiment", campaign)
            script_key = ("scripts" if campaign == "readiness_polling_sensitivity"
                          else "script_sha256")
            truth(source, "created_utc",
                  isinstance(data.get("created_utc"), str) and bool(data["created_utc"]))

        check(source, "experiment", identity[1], plan.get(identity[0]))
        absent = [field for field in PLAN_FIELDS[campaign] if field not in plan]
        truth(source, "recognized_frozen_structure", not absent)
        if absent:
            checks[-1]["missing_fields"] = absent
            return
        body = plan if campaign == "integrated_band_profile" else {
            k: v for k, v in data.items() if k not in ("created_utc", "plan_sha256")
        }
        check(source, "plan_sha256", data.get("plan_sha256"), hasher(body))
        schedule = plan["schedule"]
        truth(source, "schedule.structure",
              isinstance(schedule, list) and bool(schedule)
              and all(isinstance(item, dict) for item in schedule))

        mapping = data.get(script_key)
        truth(source, "scripts.complete",
              isinstance(mapping, dict)
              and set(PLAN_SCRIPTS[campaign]).issubset(mapping)
              and all(isinstance(v, str) and re.fullmatch(r"[0-9a-f]{64}", v)
                      for v in mapping.values()))
        script_mapping(source, data, campaign)

        if campaign == "integrated_band_profile":
            integrated(source, data, plan, hasher, producer)
        else:
            for key in ("image_id", "expected_image_id"):
                if key in plan:
                    # Provisioning validation and persistent mTLS revocation producers allow an unspecified image ID.
                    if key == "expected_image_id" and plan[key] is None:
                        continue
                    check(source, key, plan[key], docker.get("image_id"))
                    if protocol_data is not None:
                        check(source, "protocol." + key, protocol_data.get("image_id"), plan[key])
            if "commit" in plan:
                check(source, "commit", plan["commit"], git.get("commit"))
                if protocol_data is not None:
                    check(source, "protocol.commit", protocol_data.get("host_commit"),
                          plan["commit"])
            if "image_tag" in plan:
                check(source, "image_tag", plan["image_tag"], docker.get("image_tag"))
                if protocol_data is not None:
                    check(source, "protocol.image_tag", protocol_data.get("image_tag"),
                          plan["image_tag"])

        if campaign == "provisioning_validation":
            populations = plan["population_sha256_by_block"]
            truth(source, "population_sha256_by_block",
                  isinstance(populations, dict) and bool(populations))
            if isinstance(populations, dict) and isinstance(schedule, list):
                truth(source, "schedule.populations", all(
                    isinstance(item, dict)
                    and item.get("population_sha256") is not None
                    and item.get("population_sha256") == populations.get(str(item.get("repeat")))
                    for item in schedule))
            check(source, "planned_deployments", plan["planned_deployments"],
                  len(schedule) if isinstance(schedule, list) else None)
            calibration = plan["calibration"]
            if not isinstance(calibration, dict):
                truth(source, "calibration.structure", False)
            else:
                runs = calibration.get("runs")
                selection = calibration.get("selection")
                check(source, "calibration.runs_sha256", calibration.get("runs_sha256"),
                      repo_digest(runs) if isinstance(runs, str) else None)
                manifest_rel = (str(Path(runs).with_name("container_concurrency_manifest.json"))
                                if isinstance(runs, str) else None)
                check(source, "calibration.manifest_sha256", calibration.get("manifest_sha256"),
                      repo_digest(manifest_rel) if manifest_rel else None)
                check(source, "calibration.selection_sha256", calibration.get("selection_sha256"),
                      repo_digest(selection) if isinstance(selection, str) else None)
            if protocol_data is not None:
                truth(source, "protocol.smoke", protocol_data.get("smoke", 0) == 0)
                p4 = get(protocol_data, "params.P4")
                limits = plan["limits"]
                if isinstance(p4, dict):
                    truth(source, "protocol.P4", isinstance(limits, dict) and all(
                        p4.get(k) == limits.get(k) for k in
                        ("startup_sec", "provisioning_sec", "grant_batch_p95_ms", "memory_mb")))

        elif campaign == "persistent_mtls_revocation":
            repetitions, scenarios = plan["repetitions"], plan["scenarios"]
            valid = (type(repetitions) is int and 0 < repetitions <= 100000
                     and isinstance(scenarios, list) and bool(scenarios)
                     and all(s in ("A", "B", "C") for s in scenarios))
            truth(source, "repetitions_and_scenarios", valid)
            if valid:
                expected_schedule = [
                    {"key": f"{s}{r:03d}", "scenario": s, "repetition": r}
                    for r in range(1, repetitions + 1) for s in scenarios
                ]
                check(source, "schedule_configuration", hasher(expected_schedule), hasher(schedule))
            if protocol_data is not None:
                truth(source, "protocol.smoke", protocol_data.get("smoke", 0) == 0)

        elif campaign == "readiness_polling_sensitivity":
            profiles = plan["profile_sha256"]
            truth(source, "profile_sha256.structure",
                  isinstance(profiles, dict)
                  and set(profiles) == {"cbrs_winnforum", "br_anatel_privativa"})
            if isinstance(profiles, dict):
                for name, expected in profiles.items():
                    rel = name if "/" in name else f"benchmarks/profiles/{name}.json"
                    check(source, f"profile:{rel}", expected, repo_digest(rel))
                    if protocol_data is not None:
                        general = protocol_data.get("script_sha256")
                        check(source, f"protocol_profile:{rel}",
                              general.get(rel) if isinstance(general, dict) else None, expected)
            cert_hashes = plan["cert_sha256"]
            truth(source, "cert_sha256.structure",
                  isinstance(cert_hashes, dict) and set(cert_hashes) == set(PUBLIC_CERTS))
            if isinstance(cert_hashes, dict):
                for name, expected in cert_hashes.items():
                    certificate_check(source, campaign, name, expected)
            if protocol_data is not None:
                truth(source, "protocol.smoke", protocol_data.get("smoke", 0) == 0)
                if "out_root" in protocol_data:
                    value = protocol_data["out_root"]
                    truth(source, "protocol.out_root",
                          isinstance(value, str) and Path(value).resolve() == out_root.resolve())
                if "certs_dir" in protocol_data:
                    value = protocol_data["certs_dir"]
                    same = (isinstance(value, str) and certs is not None
                            and Path(value).expanduser().resolve() == certs.expanduser().resolve())
                    certificate_checks.append({
                        "source": source, "target": campaign, "file": "certs_dir",
                        "status": "match" if same else "missing" if certs is None else "mismatch",
                    })

        if "protocol_sha256" in plan:
            check(source, "protocol_sha256", plan["protocol_sha256"], public_digest(host, protocol))
        execution_manifests(source, campaign, data)

    for path, is_protocol in paths:
        source = str(path)
        hashes[source] = public_digest(host, path)
        start = len(checks)
        try:
            data = read_record(path)
        except (OSError, ValueError):
            check(source, "readable_frozen_record", True, False)
            records[source] = {"status": "invalid", "kind": "protocol" if is_protocol else "plan"}
            continue
        try:
            if is_protocol:
                check(source, "image_id", data.get("image_id"), docker.get("image_id"))
                check(source, "commit", data.get("host_commit"), git.get("commit"))
                if "image_tag" in data:
                    check(source, "image_tag", data.get("image_tag"), docker.get("image_tag"))
                script_mapping(source, data, None)
                profiles = data.get("profile_sha256")
                if profiles is not None:
                    if not isinstance(profiles, dict):
                        check(source, "profile_sha256", "mapping", None)
                    else:
                        for name, expected in profiles.items():
                            rel = name if "/" in name else f"benchmarks/profiles/{name}.json"
                            check(source, f"profile:{rel}", expected, repo_digest(rel))
            else:
                validate_plan(path, data)
        except (OSError, ValueError, TypeError, KeyError, AttributeError,
                SyntaxError, RuntimeError, ImportError) as exc:
            checks.append({"source": source, "field": "interpretable_frozen_record",
                           "expected": True, "current": False, "passed": False,
                           "error": type(exc).__name__})
        own = checks[start:]
        records[source] = {
            "kind": "protocol" if is_protocol else known.get(path, "unrecognized"),
            "status": "verified" if own and all(c["passed"] for c in own) else "failed",
        }
        if not is_protocol and known.get(path) == "integrated_band_profile":
            records[source]["provenance_note"] = (
                "O plano congelado do experimento integrado de perfis de banda registra a tag da imagem; "
                "commit e ID da imagem são registrados nos manifestos de execução."
            )

    for item in certificate_checks:
        if item["status"] in ("mismatch", "invalid"):
            field = f"certificate:{item['file']}"
            checks.append({
                "source": item["source"], "field": field,
                "expected": item.get("expected", "matching certificate directory"),
                "current": item.get("current"), "passed": False,
            })
            plan_source = str(out_root / PLAN_PATHS[item["target"]])
            if plan_source in records:
                records[plan_source]["status"] = "failed"

    individual = any(not is_protocol for _, is_protocol in paths)
    phase = ("target_plan_required" if require_target_plan else
             "individual_plans_prepared" if individual else "general_protocol_frozen")
    return {
        "status": ("verified" if checks and all(c["passed"] for c in checks)
                   and not any(c["status"] in ("mismatch", "invalid")
                               for c in certificate_checks) else "failed"),
        "phase": phase, "target": target, "target_plan_required": require_target_plan,
        "checks": checks, "sources_sha256": hashes, "records": records,
        "certificate_checks": certificate_checks,
    }


# ---------------------------------------------------------------------------
# Admission
# ---------------------------------------------------------------------------

def admission_limits(baseline: dict[str, Any]) -> tuple[dict[str, float], dict[str, Any]]:
    limits = dict(LIMITS)
    sources: dict[str, Any] = {
        "max_temp_c": "scripts/lib/run_campaign.sh; benchmarks/load/common.py",
        "max_load_1m": "scripts/lib/run_campaign.sh; benchmarks/load/common.py",
        "max_cpu_busy_pct": "scripts/lib/run_campaign.sh; benchmarks/load/common.py",
        "min_available_memory_mb": "scripts/lib/preflight_host.sh",
        "min_campaign_disk_gib": "scripts/lib/run_campaign.sh:stage_preflight",
        "min_docker_disk_gib": "scripts/lib/preflight_host.sh",
    }
    conflicts = []
    mapping = {
        "tctl_c_max": "max_temp_c",
        "load1_max": "max_load_1m",
        "cpu_pct_prior_max": "max_cpu_busy_pct",
    }
    for historical, field in mapping.items():
        values = []
        for campaign in CAMPAIGNS:
            ref = get(baseline, f"campaigns.{campaign}.configuration.thermal_gate", {})
            value = number((ref.get("value") or {}).get(historical))
            if value is not None:
                values.append((value, ref.get("source")))
        if values:
            limits[field] = values[0][0]
            sources[field] = values[0][1]
            if any(v != values[0][0] for v, _ in values):
                conflicts.append({"field": field, "values": [
                    {"value": v, "source": s} for v, s in values]})
    return limits, {"sources": sources, "conflicts": conflicts}


def transient_failures(sample: dict[str, Any], limits: dict[str, float]) -> list[str]:
    failures = []
    temp = sample.get("temperature") or {}
    for field, value, limit in (
        ("temperature", temp.get("value_c") if temp.get("identified_tctl") else None,
         limits["max_temp_c"]),
        ("load_1m", sample.get("load_1m"), limits["max_load_1m"]),
        ("cpu_busy_pct", sample.get("cpu_busy_pct"), limits["max_cpu_busy_pct"]),
    ):
        n = number(value)
        if n is None:
            failures.append(f"{field}:unavailable")
        elif n > limit:
            failures.append(f"{field}:above_limit")
    swap = get(sample, "activity.swap_active")
    if swap is True:
        failures.append("swap:active")
    elif swap is None:
        failures.append("swap:unavailable")
    return failures


def evaluate(current: dict[str, Any], frozen: dict[str, Any],
             limits: dict[str, float], require_image: bool = True, *,
             target: str = "readiness_polling_sensitivity",
             definitive: bool = False) -> dict[str, Any]:
    checks: list[dict[str, Any]] = []

    def add(name: str, value: Any, passed: bool | None, criterion: Any,
            recommendation: str, mandatory: bool = True, not_applicable: bool = False) -> None:
        if not_applicable:
            status = "not_applicable"
        elif passed is None:
            status = "unavailable"
        else:
            status = "pass" if passed else "fail"
        severity = ("informational" if status in ("pass", "not_applicable")
                    else "blocking" if mandatory else "warning")
        checks.append({
            "criterion": name, "value": value, "requirement": criterion,
            "status": status, "mandatory": mandatory, "severity": severity,
            "recommendation": recommendation if status not in ("pass", "not_applicable") else "",
        })

    def threshold(name: str, value: Any, limit: float, upper: bool,
                  recommendation: str, mandatory: bool = True) -> None:
        n = number(value)
        passed = None if n is None else (n <= limit if upper else n >= limit)
        add(name, n, passed, {"<=" if upper else ">=": limit}, recommendation, mandatory)

    interference = current.get("interference") or {}
    temp = interference.get("temperature") or {}
    threshold("temperature_tctl_c", temp.get("value_c") if temp.get("identified_tctl") else None,
              limits["max_temp_c"], True,
              "Aguarde a redução da temperatura Tctl; se o sensor estiver indisponível, verifique k10temp:Tctl.")
    threshold("load_1m", interference.get("load_1m"), limits["max_load_1m"], True,
              "Aguarde a redução da carga e examine os processos com maior consumo.")
    threshold("cpu_busy_pct", interference.get("cpu_busy_pct"), limits["max_cpu_busy_pct"], True,
              "Aguarde a redução do uso de CPU e examine os processos ativos.")
    mem = interference.get("memory") or {}
    threshold("available_memory_mb", mem.get("available_mb"), limits["min_available_memory_mb"], False,
              "Verifique o consumo de memória dos processos antes de iniciar a campanha.")
    swap = get(interference, "activity.swap_active")
    add("swap_activity", {
        "active": swap, "in_pages": get(interference, "activity.swap_in_pages"),
        "out_pages": get(interference, "activity.swap_out_pages"),
        "used_mb": mem.get("swap_used_mb")},
        None if swap is None else not swap, "no swap-in or swap-out during sample",
        "Aguarde o término da atividade de swap e verifique a pressão de memória.")

    for name, key in (("campaign_disk_gib", "campaign_filesystem"),
                      ("repository_disk_gib", "repository_filesystem")):
        threshold(name, get(current, f"hardware.{key}.free_gib"),
                  limits["min_campaign_disk_gib"], False,
                  "Verifique o espaço disponível no sistema de arquivos da campanha e do repositório.")
    docker = current.get("docker") or {}
    docker_free = get(docker, "storage.free_gib")
    threshold("docker_disk_gib", docker_free, limits["min_docker_disk_gib"], False,
              "Verifique o espaço disponível no armazenamento Docker.",
              mandatory=docker_free is not None)

    operating = current.get("os") or {}
    ac = operating.get("ac_power")
    desktop = operating.get("desktop") is True and not operating.get("laptop")
    add("ac_power", ac, ac if isinstance(ac, bool) else None, True,
        "Conecte o carregador e confirme a alimentação externa.", not_applicable=desktop and ac is None)
    clock = operating.get("clock_synchronized")
    add("clock_synchronized", clock, clock if isinstance(clock, bool) else None, True,
        "Verifique a sincronização do relógio do sistema.")

    py = current.get("python") or {}
    add("python", py.get("version"), True if py.get("available") else False,
        "benchmark Python interpreter available",
        "Verifique o interpretador definido em PY ou o ambiente .venv existente.")
    packages = py.get("packages") or {}
    absent = [p for p in REQUIRED_PACKAGES if not packages.get(p)]
    add("benchmark_dependencies", {p: packages.get(p) for p in REQUIRED_PACKAGES},
        not absent, list(REQUIRED_PACKAGES),
        "Verifique as dependências httpx e psutil no ambiente Python dos benchmarks.")

    add("docker", docker.get("available"), docker.get("available") is True, True,
        "Verifique a disponibilidade do Docker e o contexto ativo.")
    locality = docker.get("locality") or {}
    local = docker.get("daemon_local")
    locality_value = {
        "daemon_local": local,
        "status": locality.get("status", "unknown"),
        "evidence_level": locality.get("evidence_level", "none"),
        "transport": locality.get("transport", "unknown"),
        "mode": docker.get("mode"),
        "reasons": locality.get("reasons") or (
            [] if local is True else ["locality_evidence_unavailable"]),
    }
    add("docker_locality", locality_value,
        True if local is True and docker.get("available") is True else
        False if local is False else None,
        "Docker daemon on the monitored host",
        "Verifique manualmente o contexto Docker ativo; a campanha experimental requer "
        "um daemon local, rootful ou rootless, no computador monitorado.")
    unavailable_optional = [
        name for name, state in (docker.get("optional_fields_status") or {}).items()
        if state == "unavailable"
    ]
    if unavailable_optional:
        add("docker_optional_fields", unavailable_optional, None,
            "optional Docker inventory fields available",
            "Registre a indisponibilidade dos campos opcionais do Docker ao comparar os ambientes.",
            mandatory=False)
    differences = locality.get("configuration_differences") or []
    if differences:
        add("docker_configuration", differences, False,
            "Docker context and environment configuration",
            "Confira a diferença entre o contexto Docker e as variáveis de ambiente; "
            "a localidade do endpoint efetivo é avaliada separadamente.", mandatory=False)
    image_status = docker.get("image_status")
    add("docker_image", {"tag": docker.get("image_tag"), "id": docker.get("image_id"),
                         "status": image_status},
        image_status == "present", "local image present",
        "Verifique a existência local da imagem experimental pelo identificador.",
        not_applicable=not require_image)

    git = current.get("git") or {}
    tracked = git.get("tracked_changes")
    add("git_tracked", {"staged": git.get("staged"), "unstaged": git.get("unstaged")},
        None if not git.get("available") or tracked is None else not tracked,
        "no staged or unstaged tracked changes",
        "Revise e registre as alterações rastreadas antes de congelar ou executar a campanha.")
    other = git.get("other_untracked_count")
    add("git_other_untracked", {
        "count": other, "experimental_count": git.get("other_untracked_experimental_count"),
        "known_historical_archives_preserved": history_compat.known_local_archives(git)},
        None if other is None else other == 0, "review other untracked files",
        "Revise os demais arquivos não rastreados, preservando os arquivos históricos locais conhecidos.",
        mandatory=False)

    ports = interference.get("ports") or {}
    add("ports", {"checked": ports.get("checked"), "conflicts": ports.get("conflicts")},
        None if not ports.get("available") else not ports.get("conflicts"),
        "target TCP ports free",
        "Verifique os conflitos nas portas do experimento: " +
        ", ".join(str(p) for p in ports.get("conflicts", [])))

    if frozen["status"] == "not_frozen":
        add("frozen_integrity", "not_frozen", True, "verify when a new campaign is frozen",
            "", not_applicable=True)
    else:
        failed = [c for c in frozen["checks"] if not c["passed"]]
        add("frozen_integrity", {"status": frozen["status"], "failures": failed},
            frozen["status"] == "verified", "current state matches new campaign freeze",
            "Resolva a divergência em relação ao protocolo congelado da nova campanha ou prepare outra campanha.")

    governors = get(current, "cpu.governors")
    add("cpu_governors_consistent", governors,
        None if not governors else len(governors) == 1, "consistent governors across CPUs",
        "Verifique manualmente a divergência de governor entre as CPUs.",
        mandatory=bool(governors))

    containers = docker.get("containers")
    conflicting = [c for c in (containers or []) if c.get("potentially_conflicting")]
    add("docker_conflicting_containers", conflicting,
        None if containers is None else not conflicting,
        "no running SAS containers or conflicting published ports",
        "Identifique os contêineres conflitantes e avalie manualmente sua utilização.")
    add("docker_running_containers", None if containers is None else len(containers),
        None if containers is None else not containers, "no concurrent containers",
        "Avalie os contêineres em execução e seu consumo durante a campanha.", mandatory=False)

    processes = interference.get("processes") or {}
    high = processes.get("high_consumption") or []
    add("process_consumption", high,
        None if not processes.get("available") else not high,
        "diagnostic observation",
        "Examine os processos com consumo elevado: " +
        ", ".join(sorted({p["name"] for p in high})), mandatory=False)

    categorized = processes.get("categorized") or []
    locks = interference.get("package_locks")
    updates = interference.get("update_services")
    active_updates = sorted(
        unit for unit, state in (updates or {}).items()
        if state.get("active") in ("active", "activating", "reloading")
    )
    update_jobs = [u for u in active_updates if u in ("apt-daily.service", "apt-daily-upgrade.service")]
    package_activity = [
        p for p in categorized
        if p.get("category") == "updates" and p.get("activity") == "high_observed_consumption"
    ]
    busy_update = bool(locks or update_jobs or package_activity)
    update_known = locks is not None and updates is not None and processes.get("available")
    add("updates", {"active_services": active_updates, "package_locks": locks,
                    "active_processes": package_activity},
        False if busy_update else (True if update_known else None),
        "no observed update activity or package-manager locks",
        "Aguarde a conclusão das atualizações ou do gerenciador de pacotes e repita a auditoria.")
    add("resident_update_services", active_updates,
        None if updates is None else not active_updates,
        "service presence is diagnostic",
        "Verifique se os serviços de atualização residentes estão apenas aguardando ou executando trabalho.",
        mandatory=False)

    inventory = current.get("certificates") or {}
    requirements = CERTIFICATE_REQUIREMENTS[target]
    files = inventory.get("files")
    if isinstance(files, dict):
        accessible = {name: bool((files.get(name) or {}).get("readable")) for name in ALL_CERTS}
    else:
        accessible = dict(inventory.get("required_files_present") or {})
    needed = requirements["execution"]
    certs = {name: bool(accessible.get(name)) for name in needed}
    freeze_ready = all(accessible.get(name) for name in requirements["freeze"])
    execution_ready = all(certs.values())
    add("certificates", {
        "target": target, "files": certs,
        "freeze_ready": freeze_ready, "execution_ready": execution_ready,
        "generated_at_runtime": requirements["generated_at_runtime"],
        "mtls_connection_verified": False,
    }, execution_ready,
        "certificate files present and readable for selected campaign",
        "Prepare ou indique o diretório de certificados mTLS antes de executar a campanha.",
        mandatory=definitive,
        not_applicable=target == "persistent_mtls_revocation")

    if target == "persistent_mtls_revocation":
        fixture = inventory.get("temporary_pki_fixture_available")
        crypto = packages.get("cryptography")
        add("temporary_pki", {
            "fixture_available": fixture, "cryptography_available": bool(crypto),
            "generated_at_runtime": True,
        }, bool(fixture and crypto),
            "dependencies for disposable laboratory PKI",
            "Verifique a disponibilidade da fixture de PKI temporária e da biblioteca cryptography.",
            mandatory=definitive)
    else:
        ecc_cert = bool(accessible.get("server-ecc.cert"))
        ecc_key = bool(accessible.get("server-ecc.key"))
        if target == "readiness_polling_sensitivity" or ecc_cert != ecc_key:
            add("ecdsa_listener", {"server-ecc.cert": ecc_cert, "server-ecc.key": ecc_key},
                ecc_cert and ecc_key,
                "complete ECDSA pair to reproduce historical dual listeners",
                "Para reproduzir os dois listeners históricos, disponibilize server-ecc.cert "
                "e server-ecc.key; o transporte RSA deste estágio não depende do listener ECDSA.",
                mandatory=False)

    public_checks = frozen.get("certificate_checks") or []
    for index, item in enumerate(public_checks):
        state = item["status"]
        if state == "match":
            continue
        relevant = item.get("target") == target
        mandatory = state in ("mismatch", "invalid") or (definitive and relevant)
        add(f"certificate_integrity:{item['target']}:{item['file']}" if
            sum(1 for c in public_checks if c.get("target") == item.get("target")
                and c.get("file") == item.get("file")) == 1 else
            f"certificate_integrity:{item['target']}:{item['file']}:{index}",
            item, False if state in ("mismatch", "invalid") else None,
            "public certificates match frozen evidence",
            "Verifique o diretório e os certificados públicos utilizados pela campanha congelada.",
            mandatory=mandatory)

    throttle = get(current, "cpu.throttling.cooling_devices", []) or []
    active_cooling = [c for c in throttle if c.get("type") in ("Processor", "Fan")
                      and (c.get("current_state") or 0) > 0]
    if active_cooling:
        add("thermal_cooling", active_cooling, False, "diagnostic observation",
            "Avalie os indicadores de resfriamento e a temperatura Tctl.", mandatory=False)

    blockers = [c for c in checks if c["severity"] == "blocking"]
    warnings = [c for c in checks if c["severity"] == "warning"]
    result = {
        "status": "ready" if not blockers else "not_ready",
        "admitted": not blockers, "checks": checks,
        "blocking": [c["criterion"] for c in blockers],
        "warnings": [c["criterion"] for c in warnings],
        "limits": limits,
    }
    result.update(readiness_details(checks, target, definitive))
    return result


def readiness_details(checks: list[dict[str, Any]], target: str,
                      definitive: bool) -> dict[str, Any]:
    def dependency(check: dict[str, Any]) -> bool:
        name = check["criterion"]
        return (name in ("certificates", "temporary_pki", "ecdsa_listener", "frozen_integrity")
                or name.startswith("certificate_integrity:"))

    host_blockers = [c["criterion"] for c in checks
                     if c["severity"] == "blocking" and not dependency(c)]
    pending = [c["criterion"] for c in checks
               if dependency(c) and c["status"] in ("fail", "unavailable")]
    return {
        "host_readiness": {
            "status": "not_ready" if host_blockers else "ready",
            "blocking": host_blockers,
        },
        "campaign_dependencies": {
            "target": target,
            "phase": "definitive" if definitive else "preliminary",
            "status": "pending" if pending else "ready",
            "pending": pending,
        },
    }


def stability(host: Host, limits: dict[str, float], *, wait: bool,
              timeout: float = 900.0, interval: float = 5.0,
              initial: dict[str, Any] | None = None,
              monotonic: Any = None, sleep: Any = None) -> dict[str, Any]:
    """Check stability, counting collection time against the waiting deadline.

    A sample completing exactly at the deadline may pass. A later sample is
    retained but rejected. The final inventory is a separate reassessment.
    """
    clock = monotonic if monotonic is not None else time.perf_counter
    pause = sleep if sleep is not None else time.sleep
    started = utc()
    t0 = clock()
    samples: list[dict[str, Any]] = []

    def record(sample: dict[str, Any]) -> list[str]:
        failures = transient_failures(sample, limits)
        samples.append({
            "check": len(samples) + 1,
            "timestamp_utc": sample.get("timestamp_utc") or utc(),
            "elapsed_sec": round(clock() - t0, 3),
            "temperature_c": get(sample, "temperature.value_c"),
            "temperature_sensor": get(sample, "temperature.sensor"),
            "temperature_fallback": get(sample, "temperature.fallback"),
            "load_1m": sample.get("load_1m"),
            "cpu_busy_pct": sample.get("cpu_busy_pct"),
            "swap_active": get(sample, "activity.swap_active"),
            "available_memory_mb": get(sample, "memory.available_mb"),
            "passed": not failures,
            "reasons": failures,
        })
        return failures

    if not wait:
        record(initial if initial is not None else load_sample(host))
    else:
        common = host.common
        originals = {name: getattr(common, name) for name in
                     ("host_load_snapshot", "cpu_freq_snapshot", "thermal_throttling_hints",
                      "git_snapshot")}

        def capture() -> dict[str, Any]:
            sample = load_sample(host, snapshot_fn=originals["host_load_snapshot"])
            failures = record(sample)
            raw = dict(sample.get("_raw") or {})
            temp = sample["temperature"]
            # The shared gate historically accepts missing readings. Feed only this
            # private instance sentinel values so missing data cannot approve admission.
            raw["temperature_tctl_c"] = (
                temp["value_c"] if temp.get("identified_tctl") else limits["max_temp_c"] + 1)
            raw["loadavg_1m"] = (
                sample["load_1m"] if number(sample.get("load_1m")) is not None
                else limits["max_load_1m"] + 1)
            cpu = number(sample.get("cpu_busy_pct"))
            raw["cpu_percent_prior"] = cpu if cpu is not None else limits["max_cpu_busy_pct"] + 1
            if any(f.startswith("swap:") for f in failures):
                raw["loadavg_1m"] = max(raw["loadavg_1m"], limits["max_load_1m"] + 1)
            return raw

        def bounded_sleep(seconds: float) -> None:
            remaining = timeout - (clock() - t0)
            delay = max(0.0, min(seconds, remaining))
            if delay > 0:
                pause(delay)

        try:
            common.host_load_snapshot = capture
            common.cpu_freq_snapshot = lambda: {}
            common.thermal_throttling_hints = lambda: {}
            common.git_snapshot = lambda *a, **k: {}
            common.wait_thermal_gate(
                max_tctl_c=limits["max_temp_c"], max_load1=limits["max_load_1m"],
                max_cpu_pct=limits["max_cpu_busy_pct"], poll_sec=interval,
                timeout_sec=timeout, out_path=None, label="host_ready",
                monotonic=clock, sleep=bounded_sleep, clamp_sleep_to_deadline=True)
        finally:
            for name, original in originals.items():
                setattr(common, name, original)

    elapsed = clock() - t0
    passed = bool(samples and samples[-1]["passed"])
    timed_out = bool(wait and (not passed or elapsed > timeout))
    reasons = list(samples[-1]["reasons"]) if samples else ["no_samples"]
    if wait and elapsed > timeout and passed:
        passed = False
        reasons.append("deadline_exceeded")
    return {
        "requested_wait": wait, "started_utc": started, "finished_utc": utc(),
        "checks": len(samples), "wait_sec": round(elapsed, 3),
        "timeout_sec": timeout if wait else None,
        "interval_sec": interval if wait else None,
        "passed": passed, "timed_out": timed_out, "reasons": reasons,
        "approval_condition": {
            "sensor": "k10temp:Tctl", "max_temp_c": limits["max_temp_c"],
            "max_load_1m": limits["max_load_1m"],
            "max_cpu_busy_pct": limits["max_cpu_busy_pct"],
            "swap_activity": False, "consecutive_samples": 1,
        },
        "deadline_policy": (
            "O tempo de coleta conta no prazo. Leituras concluídas após o prazo são "
            "registradas e não aprovam a espera; o inventário final é uma reavaliação separada."
        ),
        "samples": samples,
    }


def recommendations(readiness: dict[str, Any], comparison: dict[str, Any]) -> list[dict[str, str]]:
    result = []
    seen = set()

    def add(priority: str, field: str, message: str) -> None:
        if message and (priority, message) not in seen:
            seen.add((priority, message))
            result.append({"priority": priority, "field": field, "recommendation": message})

    for check in readiness["checks"]:
        if check["severity"] in ("blocking", "warning"):
            add(check["severity"], check["criterion"], check["recommendation"])
    for row in comparison["rows"]:
        if row["severity"] == "warning":
            add("comparability", row["field"], row["recommendation"])
    return result


def validate_output(host: Host, out_root: Path) -> Path:
    base = out_root / "00_host_audit"
    published = host.repo / HISTORICAL
    resolved = base.resolve()
    if within(resolved, published):
        raise ValueError("output must not be written into the published historical collection")
    if resolved == host.repo or within(host.repo, resolved):
        raise ValueError("invalid audit output directory")
    if base.is_symlink():
        raise ValueError("audit output directory must not be a symbolic link")
    return base


def write_artifacts(host: Host, out_root: Path, mode: str,
                    documents: dict[str, Any]) -> Path:
    base = validate_output(host, out_root)
    base.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    directory = base / f"{stamp}-{mode}-{uuid.uuid4().hex[:8]}"
    directory.mkdir(exist_ok=False)

    def write_text(name: str, content: str) -> None:
        with (directory / name).open("x", encoding="utf-8") as fh:
            fh.write(content)

    def write_json(name: str, data: Any) -> None:
        write_text(name, json.dumps(redact(data, host.repo), indent=2,
                                    ensure_ascii=False, allow_nan=False) + "\n")

    def write_csv(name: str, rows: list[dict[str, Any]], fields: list[str]) -> None:
        with (directory / name).open("x", encoding="utf-8", newline="") as fh:
            writer = csv.DictWriter(fh, fieldnames=fields)
            writer.writeheader()
            for row in rows:
                clean = redact(row, host.repo)
                writer.writerow({
                    k: "" if clean.get(k) is None else
                    json.dumps(clean[k], ensure_ascii=False)
                    if isinstance(clean[k], (dict, list, bool)) else clean[k]
                    for k in fields
                })

    write_json("host_snapshot.json", documents["snapshot"])
    write_json("historical_baseline.json", documents["baseline"])
    write_csv("environment_comparison.csv", documents["comparison"]["rows"],
              ["campaign", "field", "historical", "historical_source", "current",
               "state", "severity", "reason", "recommendation"])
    write_json("readiness.json", documents["readiness"])
    write_csv("stability_samples.csv", documents["readiness"]["stability"]["samples"],
              ["check", "timestamp_utc", "elapsed_sec", "temperature_c",
               "temperature_sensor", "temperature_fallback", "load_1m", "cpu_busy_pct",
               "swap_active", "available_memory_mb", "passed", "reasons"])
    recs = documents["readiness"]["recommendations"]
    lines = ["Recomendações de preparação — nenhuma alteração foi aplicada ao computador.", ""]
    lines += [f"[{r['priority']}] {r['field']}: {r['recommendation']}" for r in recs]
    if not recs:
        lines.append("Nenhuma intervenção específica identificada.")
    write_text("preparation_recommendations.txt", redact("\n".join(lines) + "\n", host.repo))
    manifest = {
        "completed_utc": utc(),
        "collector_version": VERSION,
        "artifacts_sha256": {p.name: host.common.sha256_file(p)
                             for p in sorted(directory.iterdir()) if p.is_file()},
    }
    write_json("artifacts_sha256.json", manifest)
    return directory


def run_audit(host: Host, args: argparse.Namespace) -> tuple[int, Path, dict[str, Any]]:
    out_root = args.out_root
    validate_output(host, out_root)
    baseline = load_historical(host)
    limits, limit_info = admission_limits(baseline)
    ports = sorted(set(args.port if args.port is not None else TARGETS[args.target]))
    collect_args = dict(out_root=out_root, image=args.image,
                        interpreter=args.python, ports=ports, certs=args.certs_dir)
    current = collect(host, **collect_args)
    wait = args.mode == "host_ready" and args.wait
    stable = stability(host, limits, wait=wait, timeout=args.timeout,
                       interval=args.interval, initial=current["interference"])
    if wait:
        # Reassess all admission criteria after waiting; retain the final observation.
        current = collect(host, **collect_args)
        final_failures = transient_failures(current["interference"], limits)
        stable["final_recheck"] = {
            "timestamp_utc": current["interference"].get("timestamp_utc"),
            "passed": not final_failures, "reasons": final_failures,
        }

    require_target = bool(getattr(args, "require_target_plan", False))
    frozen = frozen_integrity(host, out_root, current, args.frozen_protocol,
                              args.require_frozen, target=args.target,
                              require_target_plan=require_target, certs=args.certs_dir)
    readiness = evaluate(current, frozen, limits, require_image=not args.image_optional,
                         target=args.target, definitive=require_target)
    extra = []
    if wait and not stable["passed"]:
        extra.append({
            "criterion": "stability_wait", "value": stable["reasons"],
            "requirement": stable["approval_condition"], "status": "fail",
            "mandatory": True, "severity": "blocking",
            "recommendation": "Aguarde condições estáveis e repita a verificação de admissão.",
        })
    if limit_info["conflicts"]:
        extra.append({
            "criterion": "historical_threshold_consistency", "value": limit_info["conflicts"],
            "requirement": "consistent historical admission thresholds", "status": "fail",
            "mandatory": True, "severity": "blocking",
            "recommendation": "Revise os limites divergentes entre os protocolos históricos.",
        })
    if baseline["issues"]:
        extra.append({
            "criterion": "historical_sources", "value": baseline["issues"],
            "requirement": "historical references readable", "status": "unavailable",
            "mandatory": False, "severity": "warning",
            "recommendation": "Verifique as referências históricas ausentes ou inválidas.",
        })
    for check in extra:
        readiness["checks"].append(check)
        readiness["blocking" if check["severity"] == "blocking" else "warnings"].append(check["criterion"])
    readiness["admitted"] = not readiness["blocking"]
    readiness["status"] = "ready" if readiness["admitted"] else "not_ready"
    readiness.update(readiness_details(readiness["checks"], args.target, require_target))

    comparison = compare(host, baseline, current)
    provenance = {
        "timestamp_utc": utc(), "collector": "scripts/lib/experiment_host_audit.py",
        "collector_version": VERSION, "mode": args.mode, "target": args.target,
        "commit": get(current, "git.commit"), "branch": get(current, "git.branch"),
        "historical_sources_sha256": baseline["sources_sha256"],
        "collector_sha256": host.digest(host.repo / "scripts/lib/experiment_host_audit.py"),
        "shared_collector_sha256": host.digest(host.repo / "benchmarks/load/common.py"),
        "frozen_sources_sha256": frozen["sources_sha256"],
        "system_changes_applied": False,
    }
    readiness.update({
        "provenance": provenance,
        "mode": "admission" if args.mode == "host_ready" else "diagnostic",
        "comparability": {
            "status": comparison["status"],
            "difference_count": comparison["difference_count"],
            "unavailable_count": comparison["unavailable_count"],
            "production_equivalence": comparison["production_equivalence"],
        },
        "frozen_protocol": frozen,
        "stability": stable,
        "threshold_provenance": limit_info,
        "recommendations": recommendations(readiness, comparison),
    })
    current["provenance"] = provenance
    baseline["provenance"] = provenance
    directory = write_artifacts(host, out_root, args.mode, {
        "snapshot": current, "baseline": baseline,
        "comparison": comparison, "readiness": readiness,
    })
    code = 1 if args.mode == "host_ready" and not readiness["admitted"] else 0
    return code, directory, readiness


def print_summary(directory: Path, readiness: dict[str, Any]) -> None:
    print(f"Modo: {readiness['mode']}")
    print(f"Prontidão operacional: {readiness['status']}")
    if "host_readiness" in readiness:
        print(f"Prontidão do computador: {readiness['host_readiness']['status']}")
        print(f"Dependências da campanha: {readiness['campaign_dependencies']['status']}")
    comp = readiness["comparability"]
    print(f"Comparabilidade histórica: {comp['status']} "
          f"({comp['difference_count']} diferenças; {comp['unavailable_count']} indisponíveis)")
    print(f"Congelamento da nova campanha: {readiness['frozen_protocol']['status']}")
    print("Condições bloqueantes: " + (", ".join(readiness["blocking"]) or "nenhuma"))
    print("Avisos: " + (", ".join(readiness["warnings"]) or "nenhum"))
    print("Recomendações:")
    for rec in readiness["recommendations"]:
        print(f"  - [{rec['priority']}] {rec['recommendation']}")
    if not readiness["recommendations"]:
        print("  Nenhuma intervenção específica identificada.")
    print(f"Artefatos: {directory}")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("mode", choices=("host_audit", "host_ready"))
    default_out = ROOT / "evidence/runs" / datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    p.add_argument("--out-root", type=Path,
                   default=Path(os.environ.get("OUT_ROOT") or default_out))
    p.add_argument("--image", default=os.environ.get("IMAGE_TAG") or "sas-agent:evaluation")
    p.add_argument("--python", default=os.environ.get("PY") or str(ROOT / ".venv/bin/python"))
    p.add_argument("--certs-dir", type=Path,
                   default=Path(os.environ["CERTS_DIR"]) if os.environ.get("CERTS_DIR") else None)
    p.add_argument("--target", choices=tuple(TARGETS), default=None,
                   help="Campaign stage (default: readiness_polling_sensitivity).")
    p.add_argument("--port", type=int, action="append",
                   help="Override target ports; may be repeated.")
    p.add_argument("--wait", action="store_true", help="Wait for stability in host_ready mode.")
    p.add_argument("--timeout", type=float, default=900.0)
    p.add_argument("--interval", type=float, default=5.0)
    p.add_argument("--frozen-protocol", type=Path)
    p.add_argument("--require-frozen", action="store_true",
                   help="Require the general frozen protocol.")
    p.add_argument("--require-target-plan", action="store_true",
                   help="Require the general protocol, the selected stage's plan and its execution dependencies.")
    p.add_argument("--image-optional", action="store_true",
                   help="Do not require an image for a stage that does not use one.")
    args = p.parse_args(argv)
    if args.require_target_plan and args.target is None:
        p.error("--require-target-plan requires an explicit --target")
    if args.target is None:
        args.target = "readiness_polling_sensitivity"
    env_wait = os.environ.get("WAIT_FOR_STABILITY", "0")
    if env_wait not in ("0", "1"):
        p.error("WAIT_FOR_STABILITY must be 0 or 1")
    args.wait = args.wait or env_wait == "1"
    if args.wait and args.mode != "host_ready":
        p.error("waiting is available only in host_ready mode")
    if not math.isfinite(args.timeout) or args.timeout < 0:
        p.error("--timeout must be finite and non-negative")
    if not math.isfinite(args.interval) or args.interval <= 0:
        p.error("--interval must be finite and positive")
    if args.port and any(not 1 <= port <= 65535 for port in args.port):
        p.error("--port must be between 1 and 65535")
    if not args.image or args.image.startswith("-") or any(c.isspace() for c in args.image):
        p.error("invalid image reference")

    def absolute(path: Path | None) -> Path | None:
        if path is None:
            return None
        path = path.expanduser()
        return path if path.is_absolute() else ROOT / path

    args.out_root = absolute(args.out_root)
    args.certs_dir = absolute(args.certs_dir)
    args.frozen_protocol = absolute(args.frozen_protocol)
    if args.certs_dir is None and (ROOT / "certs/harness").is_dir():
        args.certs_dir = ROOT / "certs/harness"
    if "/" in args.python and not Path(args.python).is_absolute():
        args.python = str(ROOT / args.python)
    return args


def main(argv: list[str] | None = None) -> int:
    sys.dont_write_bytecode = True
    args = parse_args(argv)
    try:
        host = Host(ROOT)
        code, directory, readiness = run_audit(host, args)
    except (OSError, ValueError, RuntimeError) as exc:
        print(f"ERROR: {type(exc).__name__}: {redact(str(exc))}", file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        print("Auditoria interrompida; nenhuma alteração do sistema foi aplicada.", file=sys.stderr)
        return 130
    print_summary(directory, readiness)
    return code


if __name__ == "__main__":
    raise SystemExit(main())
