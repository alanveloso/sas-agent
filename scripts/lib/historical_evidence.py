"""Compatibility mapping for immutable historical evidence locations and identifiers."""

from __future__ import annotations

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


def is_protected_historical_output(out) -> bool:
    text = str(out).replace("\\", "/")
    return "2026-12135/" in text and text.endswith(EARLIER_EVIDENCE_DIR)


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
