"""Compatibility mapping for immutable historical evidence locations and identifiers."""

from __future__ import annotations

import os
from pathlib import Path, PurePath

BASELINE_20261112 = "historical_baseline_20261112"
BASELINE_20261113 = "historical_baseline_20261113"

# Original directory names in the published collection.
PUBLISHED_CAMPAIGN_DIRS = {
    BASELINE_20261112: "full_integral",
    BASELINE_20261113: "complementary",
}
SOURCE_CAMPAIGN_DIRS = {
    BASELINE_20261112: "evidence/tnsm-2026-12135-full-20261112T200619Z",
    BASELINE_20261113: "evidence/tnsm-2026-12135-complementary-20261113T141440Z",
}
EARLIER_EVIDENCE_DIR = "evidence/2026-12135"
CONTROLLED_20261111_CERTS = (
    "evidence/tnsm-2026-12135-controlled-20261111T205011Z/meta/harness_certs"
)
HISTORICAL_PREFLIGHT_FILE = "preflight_article.txt"
KNOWN_LOCAL_ARCHIVES = (
    "tnsm-2026-12135-complementary-20261113T141440Z.tar.gz",
    "tnsm-2026-12135-complementary-20261113T141440Z.tar.gz.sha256",
)

LEGACY_SOURCE_IDS = {legacy: current for current, legacy in PUBLISHED_CAMPAIGN_DIRS.items()}
LEGACY_UNCERTAINTY_CORRECTIONS = {
    "P0-02": "amortized_grant_latency",
    "P0-04": "first_ready_measurement",
    "P1-07": "population_design",
    "P1-09": "provisioning_selection_limits",
}


def normalize_sources(sources: dict) -> dict:
    """Read historical or current source identifiers without merging distinct datasets."""
    result = {}
    for key, value in sources.items():
        current = LEGACY_SOURCE_IDS.get(key, key)
        if current in result:
            raise ValueError(f"duplicate historical dataset identifier: {current}")
        result[current] = value
    return result


def campaign_directory(out, campaign: str, collection: str = "campaigns") -> str:
    """Locate a published dataset, using its original directory for historical data."""
    legacy = PUBLISHED_CAMPAIGN_DIRS.get(campaign, campaign)
    root = out / "meta" / collection
    if (root / legacy).is_dir():
        return legacy
    if (root / campaign).is_dir():
        return campaign
    return legacy


PUBLISHED_EVIDENCE_DIR = "evidence/experiments"
PROTECTED_EVIDENCE_DIRS = (
    EARLIER_EVIDENCE_DIR,
    PUBLISHED_EVIDENCE_DIR,
    *SOURCE_CAMPAIGN_DIRS.values(),
    "evidence/tnsm-2026-12135-controlled-20261111T205011Z",
    "evidence/tnsm-2026-12135-audit-p2-13-20261111T194023Z",
    "evidence/tnsm-2026-12135-complementary-20261113T141029Z",
    "evidence/tnsm-2026-12135-complementary-20261113T163024Z",
    "evidence/tnsm-2026-12135-final-20261111T182327Z",
    "evidence/2026-12135-r18-colocated-20261111T225015Z",
    "evidence/tnsm-2026-12135-r18-smoke-20261113T134537Z",
    "evidence/tnsm-2026-12135-rev1-20261110T124131Z",
    "evidence/tnsm-2026-12135-sustained-txfix-20261111T005908Z",
    "evidence/tnsm-host-pilot-20261111T203503Z",
    "evidence/tnsm-script-dryrun-20261111T205307Z",
    "artifacts/raw/tnsm-factorial",
    "artifacts/raw/tnsm-2026-12135-controlled-20261111T205011Z",
    "artifacts/raw/tnsm-2026-12135-final-20261111T182327Z",
    "artifacts/raw/tnsm-2026-12135-full-20261112T200619Z",
)


def _within_historical_collection(path: PurePath) -> bool:
    parts = path.parts
    for directory in PROTECTED_EVIDENCE_DIRS:
        protected = PurePath(directory).parts
        size = len(protected)
        for index in range(len(parts) - size + 1):
            if parts[index:index + size] == protected:
                return True
    return False


def is_protected_historical_output(out) -> bool:
    """Return whether an output path is a historical collection or lies within one."""
    path = Path(out).expanduser()
    absolute = path if path.is_absolute() else Path.cwd() / path
    lexical = Path(os.path.normpath(absolute))
    resolved = absolute.resolve()
    if _within_historical_collection(lexical) or _within_historical_collection(resolved):
        return True

    root = Path(__file__).resolve().parents[2]
    for directory in PROTECTED_EVIDENCE_DIRS:
        target = (root / directory).resolve()
        if resolved == target or target in resolved.parents:
            return True

    # Other historical collections in this repository; dedicated run directories remain writable.
    evidence = root / "evidence"
    for base in (evidence, evidence.resolve()):
        runs = base / "runs"
        for candidate in (lexical, resolved):
            if candidate == base or base in candidate.parents:
                if runs not in candidate.parents:
                    return True
    return False


def normalize_uncertainty_corrections(report: dict) -> dict:
    """Read correction notes from current or historical uncertainty reports."""
    corrections = report.get("prior_corrections", {})
    result = {}
    for key, value in corrections.items():
        current = LEGACY_UNCERTAINTY_CORRECTIONS.get(key, key)
        if current in result:
            raise ValueError(f"duplicate uncertainty correction: {current}")
        result[current] = value
    return result


def known_local_archives(git: dict) -> list:
    """Read current or previously recorded snapshots of known local archives."""
    return git.get("known_historical_archives_untracked",
                   git.get("known_complementary_untracked", []))


def read_analysis_field(report: dict, field: str):
    """Read current analysis fields or their equivalents in historical reports."""
    legacy = {
        "partial_complete_cases": "complementary_complete_cases",
        "anova_crd_unblocked": "anova_crd_supplementary",
    }
    old = legacy.get(field)
    if field in report and old in report:
        raise ValueError(f"duplicate analysis field: {field}")
    if field in report:
        return report[field]
    if old is not None and old in report:
        return report[old]
    raise KeyError(field)


def read_tls_window_role(scenario: str, name: str, window: dict) -> str | None:
    """Interpret stored TLS window roles, including historical classifications."""
    role = window.get("role")
    if role == "complementary":
        return {
            ("A", "A4_A5"): "baseline",
            ("A", "A_control"): "control",
            ("B", "B_control"): "control",
            ("C", "C_control"): "control",
        }.get((scenario, name), role)
    return role


def is_tls_session_resumption_probe(observation: dict) -> bool:
    """Read the current or historical marker of a TLS session resumption probe."""
    return bool(observation.get("session_resumption_probe",
                                observation.get("supplementary", False)))
