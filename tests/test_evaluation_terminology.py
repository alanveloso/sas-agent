"""Synthetic tests for evaluation image configuration and historical JSON compatibility."""

from __future__ import annotations

import ast
import contextlib
import importlib.util
import io
import json
import os
import re
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


def load(name, relative):
    spec = importlib.util.spec_from_file_location(name, ROOT / relative)
    module = importlib.util.module_from_spec(spec)
    previous = sys.dont_write_bytecode
    sys.dont_write_bytecode = True
    try:
        spec.loader.exec_module(module)
    finally:
        sys.dont_write_bytecode = previous
    return module


compat = load("_terminology_historical_evidence", "scripts/lib/historical_evidence.py")


def tree(relative):
    return ast.parse((ROOT / relative).read_text(encoding="utf-8"))


class EvaluationTerminologyTests(unittest.TestCase):
    def test_collector_default_images(self):
        collectors = (
            "benchmarks/run_campaign.py",
            "benchmarks/load/colocated_sustained_bench.py",
            "benchmarks/load/container_concurrency_bench.py",
            "benchmarks/load/persistent_mtls_revocation_bench.py",
            "benchmarks/load/provisioning_validation.py",
        )
        for relative in collectors:
            with self.subTest(relative=relative):
                defaults = [
                    ast.literal_eval(keyword.value)
                    for node in ast.walk(tree(relative))
                    if isinstance(node, ast.Call)
                    and isinstance(node.func, ast.Attribute)
                    and node.func.attr == "add_argument"
                    and node.args
                    and isinstance(node.args[0], ast.Constant)
                    and node.args[0].value == "--image"
                    for keyword in node.keywords if keyword.arg == "default"
                ]
                self.assertEqual(defaults, ["sas-agent:evaluation"])

        plan = tree("benchmarks/load/integrated_band_profile_plan.py")
        function = next(node for node in plan.body
                        if isinstance(node, ast.FunctionDef) and node.name == "default_config")
        images = [
            ast.literal_eval(value)
            for node in ast.walk(function) if isinstance(node, ast.Dict)
            for key, value in zip(node.keys, node.values)
            if isinstance(key, ast.Constant) and key.value == "image"
        ]
        self.assertEqual(images, ["sas-agent:evaluation"])

    def test_shell_default_and_explicit_images(self):
        assignments = (
            ("scripts/evaluate.sh", "IMAGE_TAG"),
            ("scripts/lib/run_campaign.sh", "IMAGE_TAG"),
            ("scripts/lib/preflight_host.sh", "EVALUATION_IMAGE"),
        )
        for relative, variable in assignments:
            lines = [line for line in (ROOT / relative).read_text().splitlines()
                     if line.startswith(variable + "=")]
            self.assertEqual(len(lines), 1, relative)
            command = lines[0] + f'\nprintf "%s" "${variable}"'
            for env, expected in (
                ({}, "sas-agent:evaluation"),
                ({variable: "custom/sas:local"}, "custom/sas:local"),
            ):
                with self.subTest(relative=relative, env=env):
                    result = subprocess.run(["bash", "-c", command], env=env,
                                            capture_output=True, text=True, check=True)
                    self.assertEqual(result.stdout, expected)

        lines = (ROOT / "scripts/lib/preflight_host.sh").read_text().splitlines()
        line = next(line for line in lines if line.startswith("EVALUATION_IMAGE="))
        result = subprocess.run(
            ["bash", "-c", line + '\nprintf "%s" "$EVALUATION_IMAGE"'],
            env={"ARTICLE_IMAGE": "custom/sas:legacy"},
            capture_output=True, text=True, check=True)
        self.assertEqual(result.stdout, "custom/sas:legacy")

    def test_audit_default_and_explicit_images(self):
        audit = load("_terminology_audit", "scripts/lib/experiment_host_audit.py")
        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop("IMAGE_TAG", None)
            self.assertEqual(audit.parse_args(["host_audit"]).image, "sas-agent:evaluation")
            os.environ["IMAGE_TAG"] = "custom/sas:environment"
            self.assertEqual(audit.parse_args(["host_audit"]).image, "custom/sas:environment")
            self.assertEqual(
                audit.parse_args(["host_audit", "--image", "custom/sas:cli"]).image,
                "custom/sas:cli")

    def test_pipeline_default_explicit_image_and_component_integrity(self):
        from scripts.lib import evaluation_pipeline as pipeline

        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            for index, (configured, expected) in enumerate((
                (None, "sas-agent:evaluation"),
                ("custom/sas:local", "custom/sas:local"),
            )):
                root = base / f"campaign-{index}"
                root.mkdir()
                with mock.patch.dict(os.environ, {"CERTS_DIR": str(base / "certs")}):
                    os.environ.pop("IMAGE_TAG", None)
                    if configured:
                        os.environ["IMAGE_TAG"] = configured
                    campaign = pipeline.Campaign(root)
                    with mock.patch.object(pipeline, "live_commit", return_value="a" * 40):
                        campaign.begin()
                    self.assertEqual(campaign.identity["image_tag"], expected)
                    self.assertEqual(campaign.env["IMAGE_TAG"], expected)
                    components = campaign.identity["components"]
                    self.assertEqual(
                        components["scripts/lib/historical_evidence.py"],
                        pipeline.sha(ROOT / "scripts/lib/historical_evidence.py"))
                    campaign.open()
                    changed = dict(components)
                    changed["scripts/lib/historical_evidence.py"] = "0" * 64
                    with mock.patch.object(pipeline, "components", return_value=changed):
                        with self.assertRaisesRegex(ValueError, "component hashes changed"):
                            campaign.open()

    def test_renamed_overlay_and_benchmark_make_targets(self):
        overlay = ROOT / "docker-compose.frozen-evaluation.yml"
        self.assertTrue(overlay.is_file())
        self.assertFalse((ROOT / "docker-compose.frozen-article.yml").exists())
        content = overlay.read_text()
        self.assertIn("image: ${SAS_IMAGE:-sas-agent:evaluation}", content)
        self.assertIn("pull_policy: never", content)
        harness = (ROOT / "run_cbrs_tests.sh").read_text()
        self.assertIn('COMPOSE+=(-f "$SCRIPT_DIR/docker-compose.frozen-evaluation.yml")', harness)
        self.assertNotIn("docker-compose.frozen-article.yml", harness)

        makefile = (ROOT / "Makefile").read_text()
        runner = tree("benchmarks/run_campaign.py")
        arguments = {
            node.args[0].value for node in ast.walk(runner)
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
            and node.func.attr == "add_argument" and node.args
            and isinstance(node.args[0], ast.Constant)
        }
        for target, argument in (("evaluation-smoke", "--smoke"),
                                 ("evaluation-run", "--allow-dirty")):
            match = re.search(rf"(?m)^{target}:\n\t(.+)$", makefile)
            self.assertIsNotNone(match)
            self.assertEqual(
                match.group(1), f".venv/bin/python benchmarks/run_campaign.py {argument}")
            self.assertIn(argument, arguments)
        self.assertNotIn("pipeline", "\n".join(
            line for line in makefile.splitlines() if line.startswith("\t")))

    def test_historical_locations_remain_distinct(self):
        self.assertEqual(compat.SOURCE_CAMPAIGN_DIRS, {
            "historical_baseline_20261112": "evidence/tnsm-2026-12135-full-20261112T200619Z",
            "historical_baseline_20261113": "evidence/tnsm-2026-12135-complementary-20261113T141440Z",
        })
        publisher = load("_terminology_publisher", "scripts/lib/publish_experiments.py")
        self.assertEqual(publisher.FULL, publisher.REPO / compat.SOURCE_CAMPAIGN_DIRS[compat.BASELINE_20261112])
        self.assertEqual(publisher.COMP, publisher.REPO / compat.SOURCE_CAMPAIGN_DIRS[compat.BASELINE_20261113])
        self.assertNotEqual(publisher.FULL, publisher.COMP)
        self.assertEqual(
            compat.CONTROLLED_20261111_CERTS,
            "evidence/tnsm-2026-12135-controlled-20261111T205011Z/meta/harness_certs")
        self.assertTrue(compat.is_protected_historical_output("/tmp/repo/evidence/2026-12135"))
        self.assertFalse(compat.is_protected_historical_output("/tmp/repo/evidence/runs/new"))

    def test_rebuild_manifest_reads_historical_and_current_sources(self):
        rebuild = load("_terminology_rebuild", "scripts/lib/rebuild_experiments_manifest.py")
        first = {"path": "first", "agent_sha": "1" * 40, "image_id": "sha256:" + "1" * 64}
        second = {"path": "second", "agent_sha": "2" * 40, "image_id": "sha256:" + "2" * 64}
        for historical in (True, False):
            with self.subTest(historical=historical), tempfile.TemporaryDirectory() as tmp:
                out = Path(tmp)
                keys = (("full_integral", "complementary") if historical else
                        (compat.BASELINE_20261112, compat.BASELINE_20261113))
                for key in keys:
                    (out / "meta/campaigns" / key).mkdir(parents=True)
                selection = out / "meta/selection_log.json"
                original = json.dumps({"sources": {keys[0]: first, keys[1]: second},
                                       "exclusions": []})
                selection.write_text(original)
                with mock.patch.object(rebuild, "OUT", out), contextlib.redirect_stdout(io.StringIO()):
                    self.assertEqual(rebuild.main(), 0)
                manifest = json.loads((out / "manifest.json").read_text())
                self.assertEqual(manifest["sources"], {
                    compat.BASELINE_20261112: first,
                    compat.BASELINE_20261113: second,
                })
                experiments = manifest["experiments"]
                self.assertEqual(experiments["lifecycle"]["provenance"], {
                    "source_id": compat.BASELINE_20261112,
                    "agent_sha": first["agent_sha"], "image_id": first["image_id"]})
                self.assertEqual(experiments["winnforum"]["provenance"]["source_id"],
                                 compat.BASELINE_20261113)
                self.assertEqual(experiments["winnforum"]["provenance"]["image_id"],
                                 second["image_id"])
                self.assertEqual(experiments["winnforum"]["provenance"]["executed_at_utc_meta"],
                                 f"see meta/campaigns/{keys[1]}/")
                self.assertEqual(selection.read_text(), original)

        with self.assertRaisesRegex(ValueError, "duplicate"):
            compat.normalize_sources({"full_integral": first, compat.BASELINE_20261112: second})

    def test_analysis_reports_read_historical_and_current_identifiers(self):
        from analysis import uncertainty_report

        report = uncertainty_report.build_report(None)
        expected = {
            "amortized_grant_latency", "first_ready_measurement",
            "population_design", "provisioning_selection_limits",
        }
        self.assertEqual(set(report["prior_corrections"]), expected)
        historical = {"prior_corrections": {
            old: report["prior_corrections"][new]
            for old, new in compat.LEGACY_UNCERTAINTY_CORRECTIONS.items()
        }}
        self.assertEqual(compat.normalize_uncertainty_corrections(historical),
                         report["prior_corrections"])
        self.assertEqual(compat.normalize_uncertainty_corrections(report),
                         report["prior_corrections"])
        with self.assertRaisesRegex(ValueError, "duplicate"):
            compat.normalize_uncertainty_corrections({"prior_corrections": {
                "P0-02": "old", "amortized_grant_latency": "new"}})

        self.assertIsNone(compat.read_analysis_field(
            {"complementary_complete_cases": None}, "partial_complete_cases"))
        self.assertEqual(compat.read_analysis_field(
            {"partial_complete_cases": {"n_blocks": 2}}, "partial_complete_cases"),
            {"n_blocks": 2})
        self.assertEqual(compat.read_analysis_field(
            {"anova_crd_supplementary": 1}, "anova_crd_unblocked"), 1)


if __name__ == "__main__":
    unittest.main()
