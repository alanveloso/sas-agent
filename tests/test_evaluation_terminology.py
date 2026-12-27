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


class HistoricalOutputProtectionTests(unittest.TestCase):
    def test_protected_collections_and_path_forms(self):
        collections = (
            "evidence/2026-12135",
            "evidence/experiments",
            "evidence/tnsm-2026-12135-full-20261112T200619Z",
            "evidence/tnsm-2026-12135-complementary-20261113T141440Z",
            "evidence/tnsm-2026-12135-controlled-20261111T205011Z",
            "artifacts/raw/tnsm-factorial",
        )
        base = Path("/tmp/synthetic-repository")
        with mock.patch.object(Path, "cwd", return_value=base):
            for collection in collections:
                paths = (
                    str(base / collection),
                    collection,
                    f"{base / collection}/",
                    f"{base}/./{collection}//cycles/./cycle_01.json",
                    f"{base}/evidence/runs/../{collection[len('evidence/'):]}"
                    if collection.startswith("evidence/") else
                    f"{base}/artifacts/raw/new/../tnsm-factorial",
                    f"{collection}/cycles/nested",
                )
                for path in paths:
                    with self.subTest(path=path):
                        self.assertTrue(compat.is_protected_historical_output(path))

    def test_legitimate_and_similarly_named_outputs(self):
        base = Path("/tmp/synthetic-repository")
        paths = (
            base / "evidence/runs/new",
            base / "evidence/runs/new/11_recovery",
            base / "evidence/runs/experiments",
            base / "evidence/runs/2026-12135",
            base / "evidence/2026-12135-copy",
            base / "evidence/2026-121350",
            base / "evidence/experiments-new",
            base / "evidence/experiments_backup/cycles",
            base / "my-evidence/experiments",
            base / "other/experiments",
            base / "artifacts/raw/tnsm-factorial-new",
            base / "evidence/experiments/../runs/new",
            base / "evidence/2026-12135/../runs/new",
            Path("evidence/runs/new/"),
            Path("./artifacts/raw/new"),
            ROOT / "evidence/runs/new/11_recovery",
        )
        with mock.patch.object(Path, "cwd", return_value=base):
            for path in paths:
                with self.subTest(path=str(path)):
                    self.assertFalse(compat.is_protected_historical_output(path))

    def test_repository_evidence_outside_run_directories(self):
        for path in (ROOT / "evidence", ROOT / "evidence/runs",
                     ROOT / "evidence/another-historical-collection"):
            with self.subTest(path=str(path)):
                self.assertTrue(compat.is_protected_historical_output(path))

    def test_symbolic_links_to_historical_collections(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            historical = base / "evidence/experiments"
            historical.mkdir(parents=True)
            runs = base / "evidence/runs"
            runs.mkdir()
            alias = runs / "alias"
            alias.symlink_to(historical, target_is_directory=True)
            legitimate = runs / "new"
            legitimate.mkdir()
            other_alias = runs / "other-alias"
            other_alias.symlink_to(legitimate, target_is_directory=True)

            self.assertTrue(compat.is_protected_historical_output(alias))
            self.assertTrue(compat.is_protected_historical_output(alias.resolve()))
            self.assertTrue(compat.is_protected_historical_output(alias / "cycles"))
            self.assertFalse(compat.is_protected_historical_output(other_alias.resolve()))
            self.assertEqual(list(historical.iterdir()), [])

    def test_recovery_benchmark_rejects_protected_output_before_writing(self):
        module_path = ROOT / "benchmarks/load/http_mtls_sqlite_recovery_campaign.py"
        syntax = ast.parse(module_path.read_text(encoding="utf-8"))
        main = next(node for node in syntax.body
                    if isinstance(node, ast.FunctionDef) and node.name == "main")
        start = next(i for i, node in enumerate(main.body)
                     if isinstance(node, ast.Assign)
                     and any(isinstance(t, ast.Name) and t.id == "out" for t in node.targets))
        end = next(i for i, node in enumerate(main.body)
                   if isinstance(node, ast.Expr) and isinstance(node.value, ast.Call)
                   and isinstance(node.value.func, ast.Attribute)
                   and node.value.func.attr == "mkdir")
        check = ast.Module(body=main.body[start:end], type_ignores=[])
        code = compile(ast.fix_missing_locations(check), str(module_path), "exec")

        from types import SimpleNamespace
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            historical = base / "evidence/experiments"
            historical.mkdir(parents=True)
            legitimate = base / "evidence/runs/new"
            legitimate.mkdir(parents=True)

            def verify(path):
                args = SimpleNamespace(out_dir=path, start_cycle=1, cycles=1)
                exec(code, {"args": args, "history_compat": compat})

            for path in (historical, historical / "cycles", base / "evidence/2026-12135"):
                with self.subTest(path=str(path)), self.assertRaises(SystemExit):
                    verify(path)
            verify(legitimate)
            (legitimate / "cycles").symlink_to(historical, target_is_directory=True)
            with self.assertRaises(SystemExit):
                verify(legitimate)
            self.assertEqual(list(historical.iterdir()), [])


class TLSObservationTerminologyTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from benchmarks.load import persistent_mtls_revocation_bench
        cls.bench = persistent_mtls_revocation_bench

    def record(self, scenario):
        steps = {
            "A": (("A4", "A5", "A8", "A11"),
                  ("A5_control", "A9_control", "A11_control")),
            "B": (("B3_register_subject", "B4_grant_subject", "B6",
                   "B7_keepalive_subject", "B10"),
                  ("B3_register_control", "B4_grant_control", "B6_control",
                   "B7_keepalive_control", "B12_control")),
            "C": (("C3", "C7"), ("C4_control", "C9_control")),
        }[scenario]
        requests = []
        for index, (client, names) in enumerate(zip(("subject", "control"), steps)):
            previous = None
            for offset, step in enumerate(names):
                new = offset == 0
                obs = {
                    "step": step, "request_id": step, "client": f"run/{client}",
                    "local_address": ["127.0.0.1", 40000 + index],
                    "remote_address": ["127.0.0.1", 9000],
                    "socket_inode": 100 + index,
                    "server_instance": "container", "server_generation": 1,
                    "tcp_connections_started": int(new),
                    "tls_handshakes_started": int(new),
                    "tls_handshakes_completed": int(new),
                    "http_trace_observed": True, "session_resumed": False,
                    "new_handshake_observed": new,
                }
                obs["connection_classification"] = self.bench.classify_connection(obs, previous)
                obs["connection_id"] = f"run/{client}/c1"
                obs["transport_id"] = self.bench.digest(list(self.bench.endpoint_key(obs)))[:24]
                obs["keepalive_probe"] = step.startswith("B7_keepalive_")
                requests.append(obs)
                previous = obs
        return {"run_id": "run", "scenario": scenario, "requests": requests}

    def reconnect(self, record, step, *, resumed=False):
        requests = record["requests"]
        index = next(i for i, r in enumerate(requests) if r["step"] == step)
        client = requests[index]["client"]
        previous = next(
            (r for r in reversed(requests[:index]) if r["client"] == client), None)
        for offset, obs in enumerate(requests[index:]):
            if obs["client"] != client:
                continue
            first = offset == 0
            obs.update(
                local_address=["127.0.0.1", 45000],
                remote_address=list(obs["remote_address"]),
                socket_inode=999,
                connection_id=f"{client}/c2",
                tcp_connections_started=int(first),
                tls_handshakes_started=int(first),
                tls_handshakes_completed=int(first),
                new_handshake_observed=first,
                session_resumed=resumed if first else False,
            )
            obs["connection_classification"] = self.bench.classify_connection(obs, previous)
            obs["transport_id"] = self.bench.digest(list(self.bench.endpoint_key(obs)))[:24]
            previous = obs

    def test_window_roles_distinguish_baseline_control_critical_and_global(self):
        expected = {
            "A": {"A5_A8": "critical", "A8_A11": "critical", "A4_A11": "global",
                  "A4_A5": "baseline", "A_control": "control"},
            "B": {"B6_B10": "critical", "B_global": "global", "B_control": "control"},
            "C": {"C3_C7": "critical", "C_global": "global", "C_control": "control"},
        }
        for scenario, roles in expected.items():
            with self.subTest(scenario=scenario):
                windows = self.bench.connection_windows(self.record(scenario))
                self.assertEqual({name: w["role"] for name, w in windows.items()}, roles)
                for name, window in windows.items():
                    self.assertEqual(window["status"], "confirmed", name)
                for name, client, _, _, role in self.bench.WINDOWS[scenario]:
                    if role == "control":
                        self.assertEqual(client, "control", name)
                    elif role == "baseline":
                        self.assertEqual(client, "subject", name)

    def test_reconnections_remain_distinct_across_window_roles(self):
        for step, affected in (
            ("A5", ("A4_A5", "A4_A11")),
            ("A8", ("A5_A8", "A4_A11")),
            ("A11_control", ("A_control",)),
        ):
            with self.subTest(step=step):
                record = self.record("A")
                original = self.record("A")
                self.reconnect(record, step)
                requests = record["requests"]
                index = next(i for i, r in enumerate(requests) if r["step"] == step)
                changed = requests[index]
                self.assertEqual(changed["connection_classification"], "automatic_reconnection")
                for i, (before, after) in enumerate(zip(original["requests"], requests)):
                    if i < index or before["client"] != changed["client"]:
                        self.assertEqual(after, before)
                    elif i > index:
                        self.assertEqual(after["connection_classification"], "reused_connection")
                        for field in ("local_address", "remote_address", "socket_inode",
                                      "connection_id", "transport_id"):
                            self.assertEqual(after[field], changed[field])
                        self.assertEqual(after["tcp_connections_started"], 0)
                        self.assertEqual(after["tls_handshakes_started"], 0)
                windows = self.bench.connection_windows(record)
                for name, window in windows.items():
                    self.assertEqual(
                        window["status"],
                        "reconnection_observed" if name in affected else "confirmed",
                        name,
                    )

    def test_window_starting_on_new_connection_can_confirm_continuity(self):
        for resumed in (False, True):
            with self.subTest(resumed=resumed):
                record = self.record("A")
                self.reconnect(record, "A5", resumed=resumed)
                windows = self.bench.connection_windows(record)
                self.assertEqual(windows["A4_A5"]["status"], "reconnection_observed")
                self.assertEqual(windows["A4_A11"]["status"], "reconnection_observed")
                self.assertEqual(windows["A5_A8"]["status"], "confirmed")
                self.assertEqual(windows["A8_A11"]["status"], "confirmed")
                self.assertEqual(windows["A_control"]["status"], "confirmed")

    def test_scenario_b_global_window_requires_registration_start(self):
        record = self.record("B")
        windows = self.bench.connection_windows(record)
        self.assertEqual(
            windows["B_global"]["request_ids"],
            ["B3_register_subject", "B4_grant_subject", "B6",
             "B7_keepalive_subject", "B10"])
        self.assertEqual(windows["B_global"]["status"], "confirmed")
        record["requests"] = [
            r for r in record["requests"] if r["step"] != "B3_register_subject"]
        windows = self.bench.connection_windows(record)
        self.assertEqual(windows["B_global"]["status"], "insufficient_evidence")
        self.assertFalse(windows["B_global"]["complete"])
        self.assertEqual(windows["B6_B10"]["status"], "confirmed")

    def test_resumption_probe_records_specific_marker(self):
        from types import SimpleNamespace
        lab = SimpleNamespace(
            run_id="run", record={"requests": []}, observations={},
            container_id="container", generation=1, save=mock.Mock(),
        )
        subject = SimpleNamespace(stream=None, tls_session=None)
        with mock.patch.object(self.bench, "info", return_value=None), \
                mock.patch.object(self.bench.socket, "create_connection",
                                  side_effect=AssertionError("network forbidden")):
            for step in ("C9_resumption", "C12_resumption"):
                obs = self.bench.resumption_probe(lab, subject, step)
                self.assertIs(obs["session_resumption_probe"], True)
                self.assertNotIn("supplementary", obs)
                self.assertEqual(obs["unavailable_reason"], "original TLS session unavailable")
                self.assertIsNone(obs["session_resumed"])
                self.assertTrue(compat.is_tls_session_resumption_probe(obs))

        tree_ = tree("benchmarks/load/persistent_mtls_revocation_bench.py")
        rows = [
            (node.args[1].value, node.args[2].value)
            for node in ast.walk(tree_)
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
            and node.func.id == "add_row" and len(node.args) >= 3
            and isinstance(node.args[1], ast.Constant)
            and isinstance(node.args[2], ast.Constant)
        ]
        for step in ("C9_resumption", "C12_resumption"):
            self.assertIn((step, "TLS session resumption observation"), rows)
        self.assertIn(("C8", "new TLS handshake; HTTP 200"), rows)

    def test_historical_tls_classifications_remain_readable(self):
        for scenario, name, expected in (
            ("A", "A4_A5", "baseline"),
            ("A", "A_control", "control"),
            ("B", "B_control", "control"),
            ("C", "C_control", "control"),
        ):
            window = {"role": "complementary"}
            self.assertEqual(compat.read_tls_window_role(scenario, name, window), expected)
            self.assertEqual(window, {"role": "complementary"})
        self.assertEqual(compat.read_tls_window_role("A", "A5_A8", {"role": "critical"}),
                         "critical")
        self.assertEqual(compat.read_tls_window_role("A", "A4_A11", {"role": "global"}),
                         "global")
        self.assertTrue(compat.is_tls_session_resumption_probe({"supplementary": True}))
        self.assertFalse(compat.is_tls_session_resumption_probe({}))


if __name__ == "__main__":
    unittest.main()
