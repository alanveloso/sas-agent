"""Configuration, predefined request vectors and schedule for the integrated benchmark.

Expected results are derived only from the declared profile configuration and
the documented protocol contract, before any SAS Agent is started.
"""

from __future__ import annotations

import copy
import hashlib
import json
import math
import random
import sys
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

LOAD_DIR = Path(__file__).resolve().parent
ROOT = LOAD_DIR.parents[1]
for _p in (str(ROOT), str(LOAD_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from benchmarks.load.common import BATCH_MAX, DEFAULT_SEED, sha256_file  # noqa: E402
from domain.band_profile import profile_from_mapping  # noqa: E402

AGENTS = ("A", "B", "C")
PROFILE_KEYS = ("A", "B", "C", "C_replacement")
CONDITIONS = ("selective", "joint")
PHASES = (
    "provisioning",
    "enforcement",
    "isolation",
    "concurrent",
    "replacement",
    "continuity",
)
FCC_MAX_EIRP = 47.0
BUILTIN = ("cbrs_winnforum", "br_anatel_privativa")


def canonical_hash(value: Any) -> str:
    data = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(data.encode("utf-8")).hexdigest()


def default_config() -> dict[str, Any]:
    return {
        "seed": DEFAULT_SEED,
        "repeats": 5,
        "conditions": ["selective", "joint"],
        "order": "randomized",
        "image": "sas-agent:evaluation",
        "base_port": 21000,
        "populations": {"A": 1000, "B": 300, "C": 133},
        "profiles": {
            "A": "benchmarks/profiles/cbrs_winnforum.json",
            "B": "benchmarks/profiles/br_anatel_privativa.json",
            "C": "benchmarks/integrated_profiles/synth_integrated_c_20mhz.json",
            "C_replacement": (
                "benchmarks/integrated_profiles/synth_integrated_c_replacement_20mhz.json"
            ),
        },
        "profile_delivery": "file",
        "concurrent_sec": 65.0,
        "continuity_sec": 65.0,
        "observation_timeout_sec": 10.0,
        "request_timeout_sec": 15.0,
        "ready_timeout_sec": 90.0,
        "docker_timeout_sec": 120.0,
        "stop_timeout_sec": 5,
        "thermal_timeout_sec": 900.0,
        "run_timeout_sec": 840.0,
        "sample_interval_sec": 2.0,
        "probe_interval_sec": 1.0,
        "min_observations": 3,
        "late_threshold_ms": 1000.0,
        "heartbeat_safety_margin_sec": 5.0,
        "batch_size": 100,
        "heartbeat_batch_size": 1,
        "heartbeat_workers": 4,
        "cooldown_sec": 5.0,
        "thermal_gate": True,
    }


@dataclass
class ProfileSpec:
    key: str
    source: str
    source_sha256: str | None
    data: dict[str, Any]
    normalized: dict[str, Any]
    synthetic: bool
    delivery: str

    @property
    def profile_id(self) -> str:
        return str(self.data["profile_id"])

    @property
    def config_sha256(self) -> str:
        return canonical_hash(self.normalized)

    def manifest(self) -> dict[str, Any]:
        return {
            "profile_id": self.profile_id,
            "source": self.source,
            "source_sha256": self.source_sha256,
            "normalized_sha256": self.config_sha256,
            "synthetic": self.synthetic,
            "delivery": self.delivery,
            "configuration": self.data,
            "normalized_configuration": self.normalized,
        }


def _is_int(v: Any) -> bool:
    return isinstance(v, int) and not isinstance(v, bool)


def _is_num(v: Any) -> bool:
    return isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v)


def load_profile(key: str, source: str, delivery: str = "file") -> ProfileSpec:
    if not isinstance(source, str) or not source.strip():
        raise ValueError(f"{key}: profile must be a non-empty name or path")
    if delivery not in ("file", "builtin"):
        raise ValueError("profile_delivery must be 'file' or 'builtin'")

    if delivery == "builtin":
        from domain.band_profile import br_anatel_privativa_profile, cbrs_winnforum_profile

        factories = {
            "cbrs_winnforum": cbrs_winnforum_profile,
            "br_anatel_privativa": br_anatel_privativa_profile,
        }
        if source in factories:
            normalized = factories[source]().to_mapping()
            return ProfileSpec(key, source, None, copy.deepcopy(normalized), normalized,
                               False, "BAND_PROFILE")

    path = Path(source).expanduser()
    candidates = [path] if path.is_absolute() else [
        Path.cwd() / path,
        ROOT / path,
        ROOT / "benchmarks" / "profiles" / f"{source}.json",
        ROOT / "benchmarks" / "integrated_profiles" / f"{source}.json",
    ]
    found = next((p.resolve() for p in candidates if p.is_file()), None)
    if found is None:
        raise ValueError(f"{key}: profile not found: {source}")
    data = json.loads(found.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise ValueError(f"{key}: profile root must be an object")
    required = ("profile_id", "band_low_hz", "band_high_hz", "channel_width_hz",
                "regulatory_rule_id")
    missing = [k for k in required if k not in data]
    if missing:
        raise ValueError(f"{key}: missing profile fields: {missing}")
    profile = profile_from_mapping(data)
    normalized = profile.to_mapping()
    unknown = set(data) - set(normalized)
    if unknown:
        raise ValueError(f"{key}: unknown profile fields: {sorted(unknown)}")
    for name in ("band_low_hz", "band_high_hz", "channel_width_hz",
                 "eirp_reference_bandwidth_hz", "grant_duration_sec",
                 "heartbeat_interval_sec", "transmit_expire_sec"):
        if not _is_int(normalized[name]) or normalized[name] <= 0:
            raise ValueError(f"{key}: {name} must be a positive integer")
    for name in ("raster_origin_hz", "fss_exclusion_low_hz"):
        if data.get(name) is not None and not _is_int(data[name]):
            raise ValueError(f"{key}: {name} must be an integer")
    for name in ("category_a_max_eirp_dbm", "category_b_max_eirp_dbm", "fss_protection_km"):
        if not _is_num(data.get(name, normalized[name])):
            raise ValueError(f"{key}: {name} must be a finite number")
    protection = data.get("protection", {})
    if not isinstance(protection, dict):
        raise ValueError(f"{key}: protection must be an object")
    unknown_protection = set(protection) - set(normalized["protection"])
    if unknown_protection or any(not isinstance(v, bool) for v in protection.values()):
        raise ValueError(f"{key}: invalid protection flags")
    if not channels(normalized):
        raise ValueError(f"{key}: profile contains no complete aligned channel")
    synthetic = (
        profile.profile_id.startswith(("synth_", "lab_"))
        or profile.regulatory_rule_id.startswith(("SYNTH_", "LAB_"))
    )
    return ProfileSpec(key, str(found), sha256_file(found), data, normalized,
                       synthetic, "BAND_PROFILE_FILE")


def channels(p: dict[str, Any]) -> list[tuple[int, int]]:
    low, high = int(p["band_low_hz"]), int(p["band_high_hz"])
    width = int(p["channel_width_hz"])
    origin = p.get("raster_origin_hz")
    origin = low if origin is None else int(origin)
    start = low + ((origin - low) % width)
    return [(x, x + width) for x in range(start, high - width + 1, width)]


def power_limit(p: dict[str, Any]) -> float:
    """Category A limit in dBm/MHz for the registered benchmark devices."""
    return min(float(p["category_a_max_eirp_dbm"]), FCC_MAX_EIRP) - 10.0 * math.log10(
        float(p["eirp_reference_bandwidth_hz"]) / 1_000_000.0
    )


def overlaps(a: dict[str, Any], b: dict[str, Any]) -> bool:
    return a["band_low_hz"] < b["band_high_hz"] and b["band_low_hz"] < a["band_high_hz"]


def port_map(config: dict[str, Any]) -> dict[str, int]:
    base = config["base_port"]
    return {
        f"{agent}{generation}": base + generation * len(AGENTS) + i
        for generation in (0, 1)
        for i, agent in enumerate(AGENTS)
    }


def validate_config(config: dict[str, Any]) -> dict[str, ProfileSpec]:
    defaults = default_config()
    unknown = set(config) - set(defaults)
    if unknown:
        raise ValueError(f"unknown configuration fields: {sorted(unknown)}")
    missing = set(defaults) - set(config)
    if missing:
        raise ValueError(f"missing configuration fields: {sorted(missing)}")
    if not _is_int(config["seed"]) or config["seed"] < 0:
        raise ValueError("seed must be a non-negative integer")
    for name in ("repeats", "min_observations", "batch_size", "heartbeat_batch_size",
                 "heartbeat_workers", "stop_timeout_sec"):
        if not _is_int(config[name]) or config[name] < 1:
            raise ValueError(f"{name} must be a positive integer")
    for name in ("batch_size", "heartbeat_batch_size"):
        if config[name] > BATCH_MAX:
            raise ValueError(f"{name} must be <= {BATCH_MAX}")
    if config["heartbeat_workers"] > 32:
        raise ValueError("heartbeat_workers must be <= 32")
    for name in (
        "concurrent_sec", "continuity_sec", "observation_timeout_sec",
        "request_timeout_sec", "ready_timeout_sec", "docker_timeout_sec",
        "thermal_timeout_sec", "run_timeout_sec", "sample_interval_sec",
        "probe_interval_sec", "late_threshold_ms", "heartbeat_safety_margin_sec",
    ):
        if not _is_num(config[name]) or config[name] <= 0:
            raise ValueError(f"{name} must be a positive finite number")
    if not _is_num(config["cooldown_sec"]) or config["cooldown_sec"] < 0:
        raise ValueError("cooldown_sec must be >= 0")
    if not isinstance(config["thermal_gate"], bool):
        raise ValueError("thermal_gate must be boolean")
    if not isinstance(config["image"], str) or not config["image"].strip():
        raise ValueError("image must be non-empty")
    conditions = config["conditions"]
    if (
        not isinstance(conditions, list) or not conditions
        or any(c not in CONDITIONS for c in conditions)
        or len(set(conditions)) != len(conditions)
    ):
        raise ValueError(f"conditions must be a unique subset of {CONDITIONS}")
    if "selective" not in conditions:
        raise ValueError("conditions must include selective")
    if config["order"] not in ("randomized", "fixed"):
        raise ValueError("order must be randomized or fixed")
    if config["profile_delivery"] not in ("file", "builtin"):
        raise ValueError("profile_delivery must be file or builtin")
    if not _is_int(config["base_port"]) or not 1024 <= config["base_port"] <= 65530:
        raise ValueError("base_port must leave six ports within 1024–65535")
    pops = config["populations"]
    if not isinstance(pops, dict) or set(pops) != set(AGENTS):
        raise ValueError("populations must define A, B and C")
    for agent, n in pops.items():
        if not _is_int(n) or n < 1:
            raise ValueError(f"population {agent} must be a positive integer")
    refs = config["profiles"]
    if not isinstance(refs, dict) or set(refs) != set(PROFILE_KEYS):
        raise ValueError(f"profiles must define {PROFILE_KEYS}")
    profiles = {
        k: load_profile(k, refs[k], config["profile_delivery"]) for k in PROFILE_KEYS
    }
    for i, a in enumerate(PROFILE_KEYS):
        for b in PROFILE_KEYS[i + 1:]:
            if overlaps(profiles[a].normalized, profiles[b].normalized):
                raise ValueError(f"overlapping profile scopes: {a} and {b}")
            if profiles[a].profile_id == profiles[b].profile_id:
                raise ValueError(f"duplicate profile_id: {a} and {b}")
    if config["concurrent_sec"] + config["continuity_sec"] >= config["run_timeout_sec"]:
        raise ValueError("run_timeout_sec must exceed the combined observation durations")
    return profiles


def common_power(profiles: dict[str, ProfileSpec]) -> float:
    return min(10.0, *(power_limit(p.normalized) for p in profiles.values()))


def expected_grant(p: dict[str, Any], low: int, high: int, eirp: float) -> tuple[int, str]:
    """Independent oracle for a registered device on a fresh, unoccupied channel."""
    if high <= low:
        return 103, "invalid_parameter"
    if low < p["band_low_hz"] or high > p["band_high_hz"]:
        return 300, "band_profile_frequency"
    if eirp > power_limit(p):
        return 103, "band_profile_power"
    return 0, "allowed"


def expected_inquiry(p: dict[str, Any], low: int, high: int) -> dict[str, Any]:
    if high <= low:
        return {"code": 103, "cause": "invalid_parameter", "channels": []}
    if low < p["band_low_hz"] or high > p["band_high_hz"]:
        return {"code": 300, "cause": "band_profile_frequency", "channels": []}
    width = int(p["channel_width_hz"])
    origin = p.get("raster_origin_hz")
    origin = int(p["band_low_hz"]) if origin is None else int(origin)
    result = []
    cur = low
    while cur < high:
        boundary = cur + width - ((cur - origin) % width)
        end = min(high, boundary)
        result.append([cur, end])
        cur = end
    return {
        "code": 0,
        "cause": "allowed",
        "channels": result,
        "rule_applied": p["regulatory_rule_id"],
    }


def build_vectors(profiles: dict[str, ProfileSpec]) -> list[dict[str, Any]]:
    """Build one common vector set, including expectations for every profile."""
    power = common_power(profiles)
    vectors: list[dict[str, Any]] = []

    def add(name: str, family: str, operation: str, low: int, high: int,
            eirp: float | None = None, identity: str = "local") -> None:
        expected: dict[str, Any] = {}
        for key, spec in profiles.items():
            p = spec.normalized
            if identity == "unregistered":
                exp: dict[str, Any] = {"code": 103, "cause": "invalid_registration"}
            elif operation == "grant":
                assert eirp is not None
                code, cause = expected_grant(p, low, high, eirp)
                exp = {"code": code, "cause": cause}
            else:
                exp = expected_inquiry(p, low, high)
            origin = p.get("raster_origin_hz")
            origin = p["band_low_hz"] if origin is None else origin
            width = p["channel_width_hz"]
            exp["raster_aligned"] = (
                (low - origin) % width == 0 and (high - low) % width == 0
            )
            expected[key] = exp
        vectors.append({
            "vector_id": name,
            "family": family,
            "operation": operation,
            "low_hz": low,
            "high_hz": high,
            "max_eirp": eirp,
            "identity": identity,
            "expected": expected,
        })

    for key in PROFILE_KEYS:
        p = profiles[key].normalized
        low, high = channels(p)[0]
        add(f"frequency_{key}", "frequency", "grant", low, high, power)
        add(f"inquiry_{key}", "frequency", "spectrumInquiry", low, high)

    upper = max(int(s.normalized["band_high_hz"]) for s in profiles.values())
    add("outside_all", "outside", "grant", upper + 10_000_000, upper + 20_000_000, power)
    add("outside_all_inquiry", "outside", "spectrumInquiry",
        upper + 10_000_000, upper + 20_000_000)

    for key in PROFILE_KEYS:
        p = profiles[key].normalized
        low, high = channels(p)[0]
        width = high - low
        offset = max(1, width // 4)
        # Grant currently accepts in-band misaligned requests. Spectrum Inquiry
        # exposes the raster by splitting the requested interval.
        add(f"raster_{key}_inquiry", "raster", "spectrumInquiry",
            low + offset, high)
        add(f"raster_{key}_grant", "raster", "grant",
            low + offset, high, power)
        limit = power_limit(p)
        add(f"power_{key}_at_limit", "power", "grant", low, high, limit)
        add(f"power_{key}_above_limit", "power", "grant", low, high, limit + 1.0)

    low, high = channels(profiles["A"].normalized)[0]
    add("control_unregistered", "control", "grant", low, high, power,
        identity="unregistered")
    return vectors


def bind_vector(vector: dict[str, Any], cbsd_id: str) -> dict[str, Any]:
    """Adapt only the local CBSD identifier."""
    if vector["operation"] == "spectrumInquiry":
        return {
            "cbsdId": cbsd_id,
            "inquiredSpectrum": [{
                "lowFrequency": vector["low_hz"],
                "highFrequency": vector["high_hz"],
            }],
        }
    return {
        "cbsdId": cbsd_id,
        "operationParam": {
            "maxEirp": vector["max_eirp"],
            "operationFrequencyRange": {
                "lowFrequency": vector["low_hz"],
                "highFrequency": vector["high_hz"],
            },
        },
    }


def build_schedule(config: dict[str, Any]) -> list[dict[str, Any]]:
    rng = random.Random(config["seed"])
    schedule = []
    for repeat in range(1, config["repeats"] + 1):
        order = list(config["conditions"])
        if config["order"] == "randomized":
            rng.shuffle(order)
        for position, condition in enumerate(order, start=1):
            schedule.append({
                "repeat": repeat,
                "order_in_block": position,
                "condition": condition,
                "seed": config["seed"] + repeat * 1000,
            })
    return schedule


def schedule_key(item: dict[str, Any]) -> str:
    return f"r{item['repeat']:03d}_{item['condition']}"


@dataclass
class ResourcePlan:
    agent: str
    generation: int
    instance_id: str
    container: str
    volume: str
    port: int
    database_path: str
    profile_path: str
    labels: dict[str, str] = field(default_factory=dict)


def plan_resources(run_id: str, run_dir: Path, config: dict[str, Any]) -> dict[str, ResourcePlan]:
    ports = port_map(config)
    out: dict[str, ResourcePlan] = {}
    for generation in (0, 1):
        for agent in AGENTS:
            key = f"{agent}{generation}"
            instance_id = f"{run_id}-{agent.lower()}-g{generation}"
            name = f"sas-ibp-{instance_id}"
            out[key] = ResourcePlan(
                agent=agent,
                generation=generation,
                instance_id=instance_id,
                container=name,
                volume=f"{name}-data",
                port=ports[key],
                database_path=f"/data/{instance_id}.db",
                profile_path=str(run_dir / "profiles" / f"{instance_id}.json"),
                labels={
                    "sas-agent.integrated.run": run_id,
                    "sas-agent.integrated.instance": instance_id,
                },
            )
    assert_independent(out)
    return out


def assert_independent(resources: dict[str, ResourcePlan]) -> None:
    for attr in ("instance_id", "container", "volume", "port", "database_path", "profile_path"):
        values = [getattr(r, attr) for r in resources.values()]
        if len(values) != len(set(values)):
            raise ValueError(f"instance resources are not independent: {attr}")


def resource_dict(resources: dict[str, ResourcePlan]) -> dict[str, Any]:
    return {k: asdict(v) for k, v in resources.items()}
