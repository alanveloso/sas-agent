"""Synthetic orchestration contracts. No child processes, Docker or real telemetry."""

from __future__ import annotations

import ast
import fnmatch
import json
import os
import signal
import subprocess
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest import mock

from scripts.lib import evaluation_pipeline as c

COMMIT = "a" * 40
IMAGE = "sha256:" + "b" * 64
TAG = "sas-agent:evaluation"


class CampaignTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.base = Path(temp.name)
        self.root = self.base / "synthetic"
        self.root.mkdir()
        self.campaign = c.Campaign(self.root)
        self.campaign.identity = dict(commit=COMMIT, branch="main", id=self.root.name,
                                      image_tag=TAG, image_id=IMAGE, version=c.VERSION,
                                      started_utc=c.audit.utc(), design=c.DESIGN, paths=c.DIRS)
        self.popen = self.patch(c.subprocess, "Popen", side_effect=AssertionError("real command"))
        self.patch(c, "HOST_LOCK", self.base / "host.lock")
        self.patch(c, "git", side_effect=AssertionError("real Git"))

    def patch(self, obj, name, *args, **kwargs):
        patcher = mock.patch.object(obj, name, *args, **kwargs)
        self.addCleanup(patcher.stop)
        return patcher.start()

    def write(self, name, data):
        path = self.root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(data if isinstance(data, str) else json.dumps(data), encoding="utf-8")
        return path

    def test_plan_denominators(self):
        counts = [v["count"] for v in c.DESIGN.values()]
        self.assertEqual(counts, [10, 60, 30, 80])
        self.assertEqual(sum(counts), 180)
        self.assertEqual(list(self.root.iterdir()), [])

    def test_order_and_admission_before_every_collector(self):
        calls = self.collect_fixture()
        self.campaign.collect()
        self.assertEqual([name for name, _ in calls], [
            "integrated_band_profile", "provisioning_validation",
            "persistent_mtls_revocation", "readiness_polling_sensitivity"])

    def test_wrong_branch(self):
        c.git.side_effect = ["develop"]
        with self.assertRaisesRegex(ValueError, "main"):
            self.campaign.collect()
        self.popen.assert_not_called()

    def test_untracked_archives_preserved(self):
        paths = [self.write(name, "untouched") for name in c.audit.KNOWN_UNTRACKED]
        c.git.side_effect = ["main", COMMIT, ""]
        self.assertEqual(c.live_commit(), COMMIT)
        c.git.assert_called_with("status", "--porcelain", "--untracked-files=no")
        self.assertTrue(all(p.read_text() == "untouched" for p in paths))

    def test_dirty_tree(self):
        for status in ("M  main.py", " M main.py"):
            c.git.side_effect = ["main", COMMIT, status]
            with self.assertRaisesRegex(ValueError, "tracked"):
                c.live_commit()

    def test_commit_drift(self):
        c.git.side_effect = ["main", "c" * 40]
        with self.assertRaisesRegex(ValueError, "Commit"):
            c.live_commit(COMMIT)

    def test_host_ready_failure_stops_collection(self):
        calls = self.collect_fixture()
        self.campaign.admit.side_effect = subprocess.CalledProcessError(1, ["host_ready"])
        with self.assertRaises(subprocess.CalledProcessError):
            self.campaign.collect()
        self.assertEqual(calls, [])

    def prepare_fixture(self, fail=None):
        self.patch(self.campaign, "online")
        self.patch(self.campaign, "admit", return_value={"directory": "synthetic"})
        self.patch(c, "protocol", return_value={})
        self.patch(c, "check_design")
        self.patch(c, "load_plan", return_value={"schedule": []})
        calls = []

        def command(step, args, **options):
            calls.append((args, options))
            if step == fail:
                raise subprocess.CalledProcessError(2, args)
            if step == "preflight":
                self.write("meta/preflight_snapshot.json",
                           dict(gate_admit=True, image_id=IMAGE, host_commit=COMMIT))
            if step == "freeze":
                self.write(c.PROTOCOL, {})
                self.write(c.marker(self.root, step), "done")
            if args[-1] in c.DESIGN:
                self.write(c.audit.PLAN_PATHS[args[-1]], {})
        self.patch(self.campaign, "command", side_effect=command)
        self.write("meta/campaign.json", self.campaign.identity)
        return calls

    def test_preflight_failure(self):
        calls = self.prepare_fixture("preflight")
        with self.assertRaises(subprocess.CalledProcessError):
            self.campaign.prepare()
        self.assertEqual(calls[-1][0][-1], "preflight")
        self.assertFalse((self.root / c.PROTOCOL).exists())

    def protocol_fixture(self, **changes):
        data = dict(campaign_id="sas_agent_evaluation", host_commit=COMMIT, image_id=IMAGE,
                    branch="main", seed=42, smoke=0, image_tag=TAG, out_root=str(self.root),
                    script_sha256={})
        self.write("meta/preflight_snapshot.json",
                   dict(gate_admit=True, image_id=IMAGE, host_commit=COMMIT))
        self.write(c.PROTOCOL, {**data, **changes})

    def test_reject_smoke_protocol(self):
        self.protocol_fixture(smoke=1)
        with self.assertRaises(ValueError):
            c.protocol(self.root, self.campaign.identity)

    def test_missing_target_plan(self):
        self.protocol_fixture()
        for name in ("campaign", "image"):
            self.write(f"meta/{name}.json", {})
        with self.assertRaisesRegex(ValueError, "integrated_band_profile_frozen"):
            self.campaign.frozen_files()

    def test_plan_hash_mismatch(self):
        for stage, rel in c.audit.PLAN_PATHS.items():
            with self.subTest(stage=stage):
                self.write(rel, {"plan_sha256": "0" * 64, "plan": {"schedule": ["changed"]}})
                with self.assertRaisesRegex(ValueError, "hash mismatch"):
                    c.load_plan(self.root, stage)

    def test_image_divergence(self):
        self.protocol_fixture(image_id="sha256:" + "c" * 64)
        with self.assertRaises(ValueError):
            c.protocol(self.root, self.campaign.identity)

    def report(self, **changes):
        ids = [f"tests.test_{name}.Synthetic.test_ok" for name in c.REQUIRED]
        return dict(dict(count=len(ids), executed=ids, failures=[], errors=[],
                         unexpected_successes=[], skips=[]), **changes)

    def test_required_test_failure(self):
        self.assertTrue(c.suite_passed(self.report()))
        for field in ("errors", "failures", "unexpected_successes"):
            self.assertFalse(c.suite_passed(self.report(**{field: ["failed"]})))
        self.assertFalse(c.suite_passed(self.report(count=0, executed=[])))

    def test_missing_suite(self):
        report = self.report()
        report["executed"].pop()
        report["count"] -= 1
        self.assertFalse(c.suite_passed(report))

    def test_required_and_optional_skip(self):
        self.assertFalse(c.suite_passed(self.report(skips=[
            ("tests.test_http_mtls_sqlite_recovery.Test.test_case", "docker unavailable")])))
        self.assertTrue(c.suite_passed(self.report(skips=[
            ("tests.test_winnforum_evidence_parse.Test.test_case",
             "local WInnForum evidence logs not present (gitignored)")])))

    def test_prepare_only(self):
        calls = self.prepare_fixture()
        self.campaign.prepare()
        experiments = [(args[-1], env) for args, env in calls if args[-1] in c.DESIGN]
        self.assertEqual([s for s, _ in experiments], list(c.DESIGN))
        self.assertTrue(all(env == dict(PREPARE_ONLY="1", RESUME="0") for _, env in experiments))
        self.assertTrue((self.root / "meta/prepared.json").is_file())

    def test_early_audit_allowed_but_no_implicit_reuse(self):
        self.write("00_host_audit/a/readiness.json", {})
        self.patch(c, "live_commit", return_value=COMMIT)
        self.patch(c, "components", return_value={})
        self.patch(c, "environment", return_value={})
        self.campaign.begin()
        with self.assertRaisesRegex(ValueError, "already in use"):
            self.campaign.begin()

    def test_inherited_parameters_cannot_change_design(self):
        with mock.patch.dict(os.environ, dict(SMOKE="1", SEED="13", P4_PROV="0",
                RESUME="1", PREPARE_ONLY="1", PROVISIONING_VALIDATION_SEED="4",
                RECOVER_IMAGE_MISMATCH="automatic", PERSISTENT_MTLS_SCENARIOS="C",
                CERTS_DIR=str(self.base / "certs"))):
            env = c.environment(self.root, TAG, COMMIT)
        for name, value in c.FIXED.items():
            self.assertEqual(env[name], value)
        self.assertFalse({"RESUME", "PREPARE_ONLY", "RECOVER_IMAGE_MISMATCH"} & env.keys())
        self.assertIn(str(self.root), env["MANIFEST_DIR"])

    def collect_fixture(self, completed=()):
        calls = []
        admitted = []
        finished = set(completed)
        self.patch(self.campaign, "online")
        self.patch(self.campaign, "approved", return_value="approval")
        self.patch(self.campaign, "frozen_files", return_value={"plan": "hash"})
        self.patch(c, "live_commit", return_value=COMMIT)
        self.write("meta/prepared.json", {"sha256": {"plan": "hash"}})
        self.patch(self.campaign, "inspect", side_effect=lambda stage, *a, **kw:
                   {"analysis_eligible": stage in finished})

        def admit(stage):
            admitted.append(stage)
            return {"directory": "synthetic"}

        def command(step, args, **options):
            self.assertEqual(admitted.pop(), step)
            self.assertEqual(args, [c.EVALUATE, step])
            self.assertNotIn(step, finished)
            calls.append((step, options))
            finished.add(step)
        self.patch(self.campaign, "admit", side_effect=admit)
        self.patch(self.campaign, "command", side_effect=command)
        return calls

    def test_first_band(self):
        calls = self.collect_fixture()
        self.campaign.collect()
        self.assertEqual(calls[0], (c.BAND, dict(PREPARE_ONLY="0", RESUME="0")))

    def test_band_order_uses_monotonic_start_not_lexical_history(self):
        from benchmarks.load.integrated_band_profile_plan import canonical_hash
        schedule = [dict(repeat=1, condition=k, seed=1042, order_in_block=i)
                    for i, k in enumerate(("selective", "joint"), 1)]
        body = dict(schedule=schedule, configuration={}, profiles={})
        plan = dict(body, plan_sha256=canonical_hash(body))
        folder = self.root / c.DIRS[c.BAND]
        path = folder / "attempt_001"
        self.write(path / "plan.json", body)
        self.write(path / "manifest.json", dict(plan, status="interrupted", commit=COMMIT,
                                                image={"id": IMAGE}))
        for item in schedule:
            key = item["condition"]
            directory = path / "runs" / key
            start = dict(item, run_id=key, image_id=IMAGE, commit=COMMIT,
                         plan_sha256=plan["plan_sha256"], start={"monotonic_s": item["order_in_block"]})
            self.write(directory / "started.json", start)
            run = self.write(directory / "run.json", dict(start, directory=str(directory),
                                                            status="completed"))
            self.write(directory / "checksums.json", {"run.json": c.sha(run)})
        attempts, retained, done = c.band_history(folder, plan, self.campaign.identity, True)
        self.assertEqual([r["condition"] for r in attempts], ["joint", "selective"])
        self.assertEqual(len(retained), 2)
        self.assertFalse(done)
        start["start"]["monotonic_s"] = 0
        self.write(directory / "started.json", start)
        with self.assertRaisesRegex(ValueError, "treatment order"):
            c.band_history(folder, plan, self.campaign.identity, True)

    def test_resume_band_delegated_to_runner(self):
        self.write(c.DIRS[c.BAND] + "/attempt_1/manifest.json", {})
        calls = self.collect_fixture()
        with self.assertRaisesRegex(ValueError, "resume"):
            self.campaign.collect()
        self.campaign.collect(resume=True)
        self.assertEqual(calls[0][1]["RESUME"], "0")

    def test_first_provisioning(self):
        folder = self.root / c.DIRS[c.PROV]
        self.write(folder / "plan.json", {})
        self.assertEqual(c.resume_environment(c.PROV, folder)["RESUME"], "0")

    def test_resume_provisioning(self):
        self.write(c.DIRS[c.PROV] + "/attempts/001.json", {})
        calls = self.collect_fixture([c.BAND])
        self.campaign.collect(resume=True)
        self.assertEqual(calls[0], (c.PROV, dict(RESUME="1", PREPARE_ONLY="0")))

    def test_explicit_image_recovery_reason(self):
        self.write(c.DIRS[c.PROV] + "/attempts/001.json", {})
        calls = self.collect_fixture([c.BAND])
        self.campaign.collect(resume=True, reason="verified correction")
        self.assertEqual(calls[0][1]["RECOVER_IMAGE_MISMATCH"], "verified correction")
        self.assertNotIn("RECOVER_IMAGE_MISMATCH", calls[1][1])

    def test_first_revocation(self):
        self.assertEqual(c.resume_environment(c.REV, self.root)["RESUME"], "0")

    def test_resume_revocation(self):
        self.write(c.DIRS[c.REV] + "/attempts/001.json", {})
        calls = self.collect_fixture([c.BAND, c.PROV])
        self.campaign.collect(resume=True)
        self.assertEqual(calls[0][1]["RESUME"], "1")

    def test_prepared_polling_always_uses_resume(self):
        self.write(c.audit.PLAN_PATHS[c.POLL], {})
        calls = self.collect_fixture([c.BAND, c.PROV, c.REV])
        self.campaign.collect()
        self.assertEqual(calls, [(c.POLL, dict(RESUME="1", PREPARE_ONLY="0"))])

    def test_scientific_failure_is_retained(self):
        a = dict(repeat=1, condition="joint", status="system_failed")
        result = c.progress(c.BAND, {"schedule": [a]}, [a], {(1, "joint"): a}, True)
        self.assertEqual((result["failures"], result["retained"]), (1, 1))
        self.assertEqual(result["state"], "completed_with_findings")

    def test_inconclusive_collection_may_continue(self):
        a = dict(key="C001", classification="inconclusive")
        result = c.progress(c.REV, {"schedule": [a]}, [a], {"C001": a}, True)
        self.assertEqual(result["inconclusive"], 1)
        self.assertEqual(result["scientific_outcome"], "findings")
        self.assertEqual(result["recoverable"], 0)

    def test_infrastructure_failure_preserves_exit_code(self):
        self.popen.side_effect = None
        self.popen.return_value.wait.return_value = 17
        with self.assertRaises(subprocess.CalledProcessError) as err:
            self.campaign.command("synthetic", ["never-executed"])
        self.assertEqual(err.exception.returncode, 17)
        self.assertEqual(c.read(sorted((self.campaign.meta / "events").glob("*"))[-1])["exit_code"], 17)

    def test_signal_forwarded_to_private_group(self):
        self.popen.side_effect = None
        child = self.popen.return_value
        child.wait.side_effect = [c.Stopped(signal.SIGTERM), 143]
        child.returncode = 143
        child.pid = 12345
        with mock.patch.object(c.os, "killpg", side_effect=[None, ProcessLookupError]) as kill:
            with self.assertRaises(c.Stopped):
                self.campaign.command("synthetic", ["never-executed"])
        self.assertTrue(self.popen.call_args.kwargs["start_new_session"])
        self.assertEqual(kill.call_args_list[0], mock.call(12345, signal.SIGTERM))
        self.assertEqual(child.wait.call_count, 2)

    def test_resume_does_not_duplicate(self):
        calls = self.collect_fixture(c.DESIGN)
        self.campaign.collect(resume=True)
        self.assertEqual(calls, [])
        self.campaign.admit.assert_not_called()

    def test_done_without_evidence(self):
        self.write(c.marker(self.root, c.BAND), "done")
        with self.assertRaisesRegex(ValueError, "DONE"):
            c.inspect_stage(self.root, c.BAND, {"schedule": [{}]}, self.campaign.identity)

    def test_validated_evidence_without_marker(self):
        row = dict(key="A001", scenario="A", repetition=1)
        plan = dict(schedule=[row], plan_sha256="hash")
        data = dict(row, classification="expected_behavior", plan_sha256="hash",
                    commit=COMMIT, image_id=IMAGE, run_id="one")
        folder = self.root / c.DIRS[c.REV]
        self.write(folder / "manifest.json", dict(status="completed", retained_runs=1,
                   attempt_count=1, plan_sha256="hash", git={"commit": COMMIT}, image={"id": IMAGE}))
        self.write(folder / "attempts/001.json", data)
        from benchmarks.load import persistent_mtls_revocation_bench as rev
        with mock.patch.object(rev, "verify_complete") as verify:
            result = c.inspect_stage(self.root, c.REV, plan, self.campaign.identity)
        verify.assert_called_once()
        self.assertTrue(result["analysis_eligible"])
        self.assertFalse(c.marker(self.root, c.REV).exists())

    def test_host_and_campaign_locks(self):
        other = self.base / "other"
        other.mkdir()
        with c.exclusive(self.root, False):
            with self.assertRaises(ValueError), c.exclusive(other, False):
                self.fail("second host lease")
            with mock.patch.object(c, "HOST_LOCK", self.base / "other.lock"):
                with self.assertRaises(ValueError), c.exclusive(self.root, False):
                    self.fail("second directory lease")

    def test_status_during_collection_read_only(self):
        self.write("meta/campaign.json", self.campaign.identity)
        self.campaign.step = c.BAND
        self.campaign.event("running")
        before = c.files(self.root, self.root)
        with c.exclusive(self.root, False):
            status = self.campaign.status()
        self.assertEqual(status["current"], c.BAND)
        self.assertEqual(status["pending"], 180)
        self.assertEqual(c.files(self.root, self.root), before)
        self.popen.assert_not_called()

    def test_status_does_not_invent_progress_for_invalid_evidence(self):
        self.write("meta/campaign.json", self.campaign.identity)
        self.write(c.audit.PLAN_PATHS[c.BAND], "{")
        status = self.campaign.status()
        self.assertEqual(status["stages"][c.BAND]["state"], "unavailable")
        self.assertIsNone(status["retained"])
        self.assertIsNone(status["pending"])

    def test_unresolved_poll_is_not_a_recoverable_observation(self):
        row = dict(deployment_id="a", outcome="unresolved")
        progress = c.progress(c.POLL, {"schedule": [row]}, [row], {}, False)
        self.assertEqual((progress["retained"], progress["recoverable"], progress["unresolved"]),
                         (0, 0, 1))

    def test_eta_uses_only_observed_stage_durations(self):
        rows = [dict(key=str(i), duration_sec=i, classification="expected_behavior")
                for i in (4, 6, 8)]
        progress = c.progress(c.REV, {"schedule": rows + [{}, {}]}, rows,
                              {r["key"]: r for r in rows}, False)
        self.assertEqual(progress["eta_seconds"], 12)

    def test_retry_never_inflates_count(self):
        a = dict(deployment_id="one", status="completed", duration_sec=4)
        result = c.progress(c.PROV, {"schedule": [a, {}]}, [a, a], {"one": a}, False)
        self.assertEqual((result["retained"], result["attempts"], result["pending"]), (1, 2, 1))
        self.assertIsNone(result["eta_seconds"])

    def test_offline_only_after_collection(self):
        self.patch(self.campaign, "evidence", side_effect=ValueError("incomplete"))
        analysis = self.patch(self.campaign, "analysis")
        with self.assertRaises(ValueError):
            self.campaign.analyze()
        analysis.assert_not_called()
        self.campaign.evidence.side_effect = None
        self.campaign.evidence.return_value = {s: {"analysis_eligible": True} for s in c.DESIGN}
        self.campaign.analyze()
        self.assertEqual([call.args[0] for call in analysis.call_args_list], list(c.ANALYSES))

    def test_partial_analysis_label(self):
        self.patch(self.campaign, "evidence", return_value={
            s: {"analysis_eligible": s == c.PROV} for s in c.DESIGN})
        analysis = self.patch(self.campaign, "analysis")
        self.campaign.analyze(partial=True)
        self.assertTrue(all(call.args[1] for call in analysis.call_args_list))
        self.assertNotIn(c.POLL, [call.args[0] for call in analysis.call_args_list])

    def test_versioned_analysis_and_reuse(self):
        self.campaign.plans[c.PROV] = {"plan_sha256": "hash"}
        self.patch(self.campaign, "analysis_spec", return_value={"command": ["synthetic"]})
        c.git.side_effect = None
        c.git.return_value = COMMIT

        def command(step, args):
            folder = Path(args[-1])
            self.write(folder / "provisioning_validation.json", {
                "collection_complete": True, "plan_sha256": "hash", "recalibration_performed": False})
            for name in ("summary", "deployments", "paired_comparisons"):
                self.write(folder / f"{name}.csv", "header\n")
            log = self.write("logs/test.log", "synthetic")
            return dict(exit_code=0, log="logs/test.log", log_sha256=c.sha(log))
        run = self.patch(self.campaign, "command", side_effect=command)
        first = self.campaign.analysis(c.PROV, False)
        self.assertEqual(self.campaign.analysis(c.PROV, False, verify=True), first)
        self.assertEqual(run.call_count, 1)
        second = self.campaign.analysis(c.PROV, False, regenerate=True)
        self.assertNotEqual(first["receipt"], second["receipt"])
        self.assertEqual(c.sha(self.root / first["receipt"]), first["sha256"])

    def test_checksums_exclude_themselves(self):
        results = {}
        for name, config in c.DESIGN.items():
            results[name] = dict(state="completed", planned=config["count"], retained=config["count"])
            self.write(f"meta/collected/{name}.json", {"artifacts": {}})
        self.patch(self.campaign, "evidence", return_value=results)
        self.patch(self.campaign, "approved", return_value="ok")
        self.patch(self.campaign, "analysis", return_value={"verified": True})
        self.patch(self.campaign, "frozen_files", return_value={})
        self.campaign.validate()
        index, = (self.campaign.meta / "validation").glob("*/checksums.sha256")
        text = index.read_text()
        self.assertNotIn("checksums.sha256", text)
        self.assertIn(c.sha(index.with_name("manifest.json")), text)

    def test_no_private_files_or_locks(self):
        for name in ("server.key", "cert.pem", "token.json", "credentials.txt",
                     ".lock", "evidence.tmp", "staging.tmp.json", "harness_certs/server.cert"):
            self.write(name, "not evidence")
        path = self.write("manifest.json", {})
        self.assertEqual(c.files(self.root, self.root), {"manifest.json": c.sha(path)})

    def test_no_cleanup_or_git_writes(self):
        tree = ast.parse(Path(c.__file__).read_text())
        attributes = {node.func.attr for node in ast.walk(tree)
                      if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)}
        self.assertFalse(attributes & {"unlink", "rmtree", "rmdir", "system"})
        verbs = {call.args[0].value for call in ast.walk(tree)
                 if isinstance(call, ast.Call) and isinstance(call.func, ast.Name)
                 and call.func.id == "git"}
        self.assertEqual(verbs, {"status", "rev-parse", "branch"})

    def test_historical_all_untouched(self):
        runner = (c.ROOT / "scripts/lib/run_campaign.sh").read_text()
        historical = runner.split("stage_all() {", 1)[1].split("\n}", 1)[0]
        self.assertIn("stage_unittest", historical)
        self.assertIn("stage_security_tests", historical)
        for name in (*c.DESIGN, "pipeline"):
            self.assertNotIn(name, historical)
        self.assertIn("SAS_EVALUATION_PIPELINE", runner)


    def integrated_fixture(self, unfavorable=False, previous=True):
        from benchmarks.load import integrated_band_profile_bench as band
        from benchmarks.load import integrated_band_profile_evidence as evidence
        from benchmarks.load.integrated_band_profile_plan import PHASES, canonical_hash
        from analysis.validate_integrated_band_profile import validate

        self.root = self.base / ("integrated-" + str(len(list(self.base.iterdir()))))
        self.root.mkdir()
        self.campaign.root = self.root
        self.campaign.meta = self.root / "meta"
        self.campaign.identity["id"] = self.root.name
        self.write("meta/campaign.json", self.campaign.identity)
        folder = self.root / c.DIRS[c.BAND]
        schedule = [dict(repeat=1, condition=k, seed=1042, order_in_block=i)
                    for i, k in enumerate(("selective", "joint"), 1)]
        body = dict(schedule=schedule, configuration={}, profiles={})
        plan = dict(body, plan_sha256=canonical_hash(body))
        self.campaign.plans = {s: plan for s in c.DESIGN}
        self.write(c.audit.PLAN_PATHS[c.BAND], dict(plan=body, plan_sha256=plan["plan_sha256"]))

        def attempt(name, status):
            path = folder / name
            self.write(path / "plan.json", body)
            manifest = dict(body, plan_sha256=plan["plan_sha256"], status=status,
                            commit=COMMIT, image={"id": IMAGE}, runs=[], cleanup_errors=[])
            self.write(path / "manifest.json", manifest)
            return path, manifest

        def add_run(path, item, run_id, status, order):
            directory = path / "runs" / run_id

            def at(offset):
                elapsed = float(order * 10 + offset)
                moment = datetime(2026, 1, 1, tzinfo=timezone.utc) + timedelta(seconds=elapsed)
                return {"timestamp_utc": moment.strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
                        "monotonic_s": elapsed}

            start = dict(item, run_id=run_id, image_id=IMAGE, commit=COMMIT,
                         plan_sha256=plan["plan_sha256"], attempt=path.name,
                         start=at(0))
            self.write(directory / "started.json", start)
            selected = list(PHASES) if status == "completed" else list(PHASES[:2])
            phases, events = [], []

            def event(name, phase, moment, **data):
                events.append(dict(
                    experiment_id=band.EXPERIMENT, run_id=run_id, repeat=item["repeat"],
                    order_in_block=item["order_in_block"], condition=item["condition"],
                    seed=item["seed"], warmup=0, sequence=len(events) + 1,
                    **moment, phase=phase, event=name, phase_name=phase, **data))

            for index, name in enumerate(selected):
                begin = at(5 * index / len(selected))
                end = at(5 * (index + 1) / len(selected))
                failed = status != "completed" and index == len(selected) - 1
                record = dict(phase=name, start=begin,
                              status="incomplete" if failed else "completed", end=end,
                              duration_s=end["monotonic_s"] - begin["monotonic_s"])
                phases.append(record)
                event("phase_start", name, begin)
                event("phase_end", name, end, status=record["status"],
                      duration_s=record["duration_s"])
            completed = [p["phase"] for p in phases if p["status"] == "completed"]
            row = dict(start, experiment_id=band.EXPERIMENT, directory=str(directory),
                       status=status, end=at(5), duration_s=5,
                       failure_class=("interrupted" if status == "incomplete" else
                                      "measured_system" if status == "system_failed" else None),
                       error=None if status == "completed" else f"synthetic {status}",
                       observed_system_failure=status == "system_failed",
                       external_interruption=status == "incomplete",
                       instances=[], intervention={}, continuity={}, phases=phases,
                       completed_phases=completed,
                       failed_phase=None if status == "completed" else selected[-1],
                       not_completed_phases=[p for p in PHASES if p not in completed])
            row["resume_eligible"] = evidence.resume_eligible(row)
            self.write(directory / "run.json", row)
            for stream in ("requests", "events", "telemetry", "checks", "failures", "availability"):
                self.write(directory / f"{stream}.jsonl",
                           "".join(json.dumps(e) + "\n" for e in events) if stream == "events" else "")
            self.write(directory / "checksums.json", evidence.checksums(directory))
            return row

        history = []
        prior = None
        if previous:
            prior, old = attempt("attempt_001", "interrupted")
            history.append(add_run(prior, schedule[0], "run-interrupted", "incomplete", 0))
            self.write(folder / "latest_attempt.json",
                       dict(attempt=prior.name, manifest=str(prior / "manifest.json"),
                            status="interrupted"))

        state = "completed_with_violations" if unfavorable else "completed"
        final, manifest = attempt("attempt_002", state)
        rows = [
            add_run(final, schedule[0], "run-selective",
                    "system_failed" if unfavorable else "completed", 1),
            add_run(final, schedule[1], "run-joint", "completed", 2),
        ]
        history.extend(rows)
        manifest["runs"] = [band.run_row(r) for r in rows]
        # The collector serializes history by attempt and run directory names,
        # independently of the experimental order preserved in manifest["runs"].
        serialized_history = band.attempt_history(folder, plan["plan_sha256"])
        self.assertCountEqual([r["run_id"] for r in serialized_history],
                              [r["run_id"] for r in history])
        manifest["attempt_history"] = [
            dict(run_id=r["run_id"], repeat=r["repeat"], condition=r["condition"],
                 status=r["status"], failure_class=r["failure_class"],
                 resume_eligible=evidence.resume_eligible(r), directory=r["directory"])
            for r in serialized_history
        ]
        self.write(final / "manifest.json", manifest)
        evidence.write_csv(final / "runs.csv", manifest["runs"], band.RUN_FIELDS)
        evidence.write_csv(final / "comparison.csv", evidence.compare_runs(rows))
        evidence.write_csv(final / "attempt_history.csv", manifest["attempt_history"])
        pointer = dict(attempt=final.name, manifest=str(final / "manifest.json"), status=state)
        self.write(folder / "latest_attempt.json", pointer)
        report = validate(final)
        self.assertEqual(report["integrity"], "pass", report["errors"])
        self.write(folder / "validation_latest.json", report)

        admission = self.root / "meta/admissions" / c.BAND / "001.json"
        if not admission.exists():
            self.write(admission, {"approval": "approval"})
        if not isinstance(self.campaign.approved, mock.Mock):
            self.patch(self.campaign, "approved", return_value="approval")
            self.patch(c, "check_admission")
            self.patch(self.campaign, "admit", side_effect=AssertionError("new measurement admission"))

        calls = []

        def command(step, args, **options):
            calls.append((step, args))
            self.assertEqual(step, "validate-integrated")
            self.assertEqual(args[2:], ["analysis/validate_integrated_band_profile.py", str(final)])
            Path(options["stdout_path"]).write_text(json.dumps(validate(final)), encoding="utf-8")
            return {"exit_code": 0}

        if not isinstance(self.campaign.command, mock.Mock):
            self.validation_calls = calls
            self.patch(self.campaign, "command", side_effect=lambda *a, **kw: self.validation_handler(*a, **kw))
        self.validation_handler = command
        self.validation_calls = calls
        return dict(folder=folder, final=final, prior=prior, plan=plan, report=report,
                    pointer=pointer, calls=calls)

    def snapshot(self, base=None):
        base = base or self.root
        return {str(p.relative_to(base)): p.read_bytes()
                for p in sorted(base.rglob("*")) if p.is_file()}

    def raw_integrated(self, fixture):
        final = fixture["final"]
        folder = fixture["folder"]
        derived = {final / "runs.csv", final / "comparison.csv",
                   folder / "latest_attempt.json", folder / "validation_latest.json"}
        return {str(p): p.read_bytes() for p in folder.rglob("*")
                if p.is_file() and p not in derived}

    def test_integrated_derived_artifacts_recover_without_measurements(self):
        for case in ("missing_pointer", "previous_pointer", "missing_validation",
                     "previous_validation", "empty_validation", "truncated_validation"):
            with self.subTest(case=case):
                f = self.integrated_fixture(unfavorable=True, previous=case != "missing_pointer")
                folder, final = f["folder"], f["final"]
                old_validation = None
                if case in ("missing_pointer", "previous_pointer"):
                    if case == "missing_pointer":
                        (folder / "latest_attempt.json").unlink()
                    else:
                        prior = f["prior"]
                        self.write(folder / "latest_attempt.json",
                                   dict(attempt=prior.name, manifest=str(prior / "manifest.json"),
                                        status="interrupted"))
                    self.write(final / "runs.csv", "run_id\n")
                    (final / "comparison.csv").unlink()
                if case == "missing_validation":
                    (folder / "validation_latest.json").unlink()
                elif case == "previous_validation":
                    old_validation = json.dumps(dict(f["report"], attempt=str(f["prior"].resolve()),
                                                     integrity="fail"))
                elif case == "empty_validation":
                    old_validation = ""
                elif case == "truncated_validation":
                    old_validation = '{"attempt": '
                if old_validation is not None:
                    self.write(folder / "validation_latest.json", old_validation)

                raw = self.raw_integrated(f)
                result = self.campaign.inspect(c.BAND, "approval")
                self.assertEqual(result["state"], "completed_with_findings")
                self.assertEqual(result["scientific_outcome"], "findings")
                self.assertEqual(result["retained"], 2)
                self.assertEqual(result["attempts"], 2 if f["prior"] is None else 3)
                self.assertEqual(self.raw_integrated(f), raw)
                self.assertEqual(c.read(folder / "latest_attempt.json"), f["pointer"])
                self.assertEqual(c.read(folder / "validation_latest.json"), f["report"])
                self.assertEqual(f["report"]["functional_outcome"], "violations_observed")
                self.assertEqual([step for step, _ in f["calls"]], ["validate-integrated"])
                self.assertTrue((self.root / "meta/collected" / f"{c.BAND}.json").is_file())
                if old_validation is not None:
                    backups = list((self.root / "meta/recovery").glob("*/previous-validation_latest.json"))
                    self.assertEqual([p.read_text() for p in backups], [old_validation])

                certified = self.snapshot()
                self.assertEqual(self.campaign.inspect(c.BAND, "approval"), result)
                self.assertEqual(self.snapshot(), certified)
                self.assertEqual(len(f["calls"]), 1)

    def test_integrated_resume_preserves_unfavorable_completed_collection(self):
        f = self.integrated_fixture(unfavorable=True)
        (f["folder"] / "validation_latest.json").unlink()
        original = self.campaign.inspect

        def inspect(stage, approval, **kwargs):
            if stage == c.BAND:
                return original(stage, approval, **kwargs)
            return {"analysis_eligible": True}

        with mock.patch.object(self.campaign, "inspect", side_effect=inspect):
            self.campaign.collect(resume=True)
            self.campaign.collect(resume=True)
        self.assertEqual([step for step, _ in f["calls"]], ["validate-integrated"])
        self.campaign.admit.assert_not_called()
        checkpoint = c.read(self.root / "meta/collected" / f"{c.BAND}.json")
        self.assertEqual(checkpoint["summary"]["state"], "completed_with_findings")

    def test_integrated_valid_collection_without_done_marker(self):
        f = self.integrated_fixture()
        before = self.snapshot(f["folder"])
        result = self.campaign.inspect(c.BAND, "approval")
        self.assertEqual(result["state"], "completed")
        self.assertEqual(f["calls"], [])
        self.assertEqual(self.snapshot(f["folder"]), before)
        self.assertFalse(c.marker(self.root, c.BAND).exists())

    def test_integrated_changes_after_certification_are_rejected(self):
        for certified in ("done", "checkpoint"):
            for change in ("raw", "validation", "pointer"):
                with self.subTest(certified=certified, change=change):
                    f = self.integrated_fixture()
                    if certified == "checkpoint":
                        self.campaign.inspect(c.BAND, "approval")
                    else:
                        self.write(c.marker(self.root, c.BAND), "done")
                    if change == "raw":
                        run = f["final"] / "runs/run-selective/run.json"
                        data = c.read(run)
                        data["duration_s"] = 99
                        self.write(run, data)
                    elif change == "validation":
                        (f["folder"] / "validation_latest.json").unlink()
                    else:
                        (f["folder"] / "latest_attempt.json").unlink()
                    before = self.snapshot()
                    with self.assertRaises(ValueError):
                        self.campaign.inspect(c.BAND, "approval")
                    self.assertEqual(self.snapshot(), before)
                    self.assertEqual(f["calls"], [])

    def test_integrated_ambiguous_or_corrupt_evidence_requires_review(self):
        for case in ("duplicate_completed", "unknown_pointer", "corrupt_raw", "unknown_report"):
            with self.subTest(case=case):
                f = self.integrated_fixture()
                folder = f["folder"]
                (folder / "validation_latest.json").unlink()
                if case == "duplicate_completed":
                    prior = f["prior"] / "manifest.json"
                    data = c.read(prior)
                    data["status"] = "completed"
                    self.write(prior, data)
                    (folder / "latest_attempt.json").unlink()
                elif case == "unknown_pointer":
                    self.write(folder / "latest_attempt.json", dict(f["pointer"], attempt="attempt_999"))
                elif case == "corrupt_raw":
                    self.write(f["final"] / "runs/run-joint/events.jsonl", "changed")
                else:
                    self.write(folder / "validation_latest.json",
                               dict(f["report"], functional_outcome="violations_observed"))
                before = self.snapshot()
                with self.assertRaises(ValueError):
                    self.campaign.inspect(c.BAND, "approval")
                self.assertEqual(self.snapshot(), before)
                self.assertEqual(f["calls"], [])

    def test_integrated_history_preserves_distinct_execution_and_storage_orders(self):
        import csv
        from benchmarks.load import integrated_band_profile_evidence as evidence

        f = self.integrated_fixture(unfavorable=True)
        final = f["final"]
        manifest = c.read(final / "manifest.json")
        self.assertEqual([r["run_id"] for r in manifest["runs"]],
                         ["run-selective", "run-joint"])
        expected_history = ["run-interrupted", "run-joint", "run-selective"]
        self.assertEqual([r["run_id"] for r in manifest["attempt_history"]], expected_history)

        def csv_rows(name):
            with (final / name).open(newline="", encoding="utf-8") as fh:
                return list(csv.DictReader(fh))

        self.assertEqual([r["run_id"] for r in csv_rows("runs.csv")],
                         ["run-selective", "run-joint"])
        history = csv_rows("attempt_history.csv")
        self.assertEqual([r["run_id"] for r in history], expected_history)
        self.assertEqual(history[0]["status"], "incomplete")
        self.assertEqual(history[0]["resume_eligible"], "True")
        self.assertEqual(
            [r["resume_eligible"] for r in manifest["attempt_history"]],
            [True, False, False])
        comparison = csv_rows("comparison.csv")
        self.assertTrue(comparison)
        self.assertEqual({(r["selective_run_id"], r["joint_run_id"]) for r in comparison},
                         {("run-selective", "run-joint")})
        runs = [c.read(final / "runs" / name / "run.json")
                for name in ("run-selective", "run-joint")]
        self.assertLess(runs[0]["start"]["monotonic_s"], runs[1]["start"]["monotonic_s"])
        for directory in (f["prior"] / "runs/run-interrupted",
                          final / "runs/run-selective", final / "runs/run-joint"):
            self.assertEqual(c.read(directory / "checksums.json"), evidence.checksums(directory))

    def test_integrated_invalid_phase_records_are_rejected(self):
        from analysis.validate_integrated_band_profile import validate
        from benchmarks.load import integrated_band_profile_evidence as evidence

        f = self.integrated_fixture()
        path = f["final"] / "runs/run-selective/run.json"
        original = c.read(path)
        self.assertEqual(original["completed_phases"], [p["phase"] for p in original["phases"]])
        self.assertEqual(original["not_completed_phases"], [])
        for run_path in (f["prior"] / "runs/run-interrupted/run.json", path):
            run = c.read(run_path)
            self.assertEqual(run["run_id"], run_path.parent.name)
            self.assertEqual(run["start"], c.read(run_path.parent / "started.json")["start"])
            times = [run["start"]["monotonic_s"]]
            for phase in run["phases"]:
                times.extend([phase["start"]["monotonic_s"], phase["end"]["monotonic_s"]])
                self.assertAlmostEqual(
                    phase["duration_s"],
                    phase["end"]["monotonic_s"] - phase["start"]["monotonic_s"])
            times.append(run["end"]["monotonic_s"])
            self.assertEqual(times, sorted(times))
            self.assertEqual(c.read(run_path.parent / "checksums.json"),
                             evidence.checksums(run_path.parent))
        previous = c.read(f["prior"] / "runs/run-interrupted/run.json")
        self.assertEqual(previous["phases"][-1]["status"], "incomplete")
        self.assertEqual(previous["failed_phase"], previous["phases"][-1]["phase"])
        self.assertTrue(previous["resume_eligible"])

        for case in ("missing", "reordered", "string"):
            with self.subTest(case=case):
                run = json.loads(json.dumps(original))
                if case == "missing":
                    run["phases"].pop()
                elif case == "reordered":
                    run["phases"][0], run["phases"][1] = run["phases"][1], run["phases"][0]
                else:
                    run["phases"] = [p["phase"] for p in run["phases"]]
                self.write(path, run)
                self.write(path.parent / "checksums.json", evidence.checksums(path.parent))
                report = validate(f["final"])
                self.assertEqual(report["integrity"], "fail")
                self.assertFalse(any("checksum mismatch" in e for e in report["errors"]))

    def test_integrated_failed_recovery_validation_does_not_publish(self):
        f = self.integrated_fixture()
        (f["folder"] / "validation_latest.json").unlink()
        self.campaign.command.side_effect = subprocess.CalledProcessError(1, ["validator"])
        before = self.snapshot(f["folder"])
        with self.assertRaises(subprocess.CalledProcessError):
            self.campaign.inspect(c.BAND, "approval")
        self.assertEqual(self.snapshot(f["folder"]), before)
        self.assertFalse((self.root / "meta/collected" / f"{c.BAND}.json").exists())

    def test_status_does_not_recover_integrated_artifacts(self):
        f = self.integrated_fixture(unfavorable=True)
        (f["folder"] / "latest_attempt.json").unlink()
        self.write(f["folder"] / "validation_latest.json", "{")
        before = self.snapshot()
        status = self.campaign.status()
        self.assertEqual(status["stages"][c.BAND]["retained"], 2)
        self.assertEqual(status["stages"][c.BAND]["scientific_outcome"], "findings")
        self.assertEqual(self.snapshot(), before)
        self.assertEqual(f["calls"], [])
        self.popen.assert_not_called()

    def test_pipeline_interface_and_identifiers(self):
        entry = (c.ROOT / "scripts/evaluate.sh").read_text()
        self.assertIn("  pipeline)\n", entry)
        self.assertIn("pipeline {plan|prepare|tests|collect|analyze|validate|status|resume|run}", entry)
        self.assertIn('scripts/lib/evaluation_pipeline.py', entry)
        self.assertEqual(c.VERSION, "sas-agent/evaluation-v1")
        with mock.patch("sys.stdout") as output:
            self.assertEqual(c.main(["plan"]), 0)
        plan = json.loads("".join(call.args[0] for call in output.write.call_args_list))
        self.assertEqual(plan["version"], "sas-agent/evaluation-v1")
        self.assertEqual(plan["planned"], 180)

        self.patch(c, "live_commit", return_value=COMMIT)
        self.patch(c, "components", return_value={"scripts/lib/evaluation_pipeline.py": "hash"})
        with mock.patch.dict(os.environ, {"CERTS_DIR": str(self.base / "certs")}):
            self.campaign.begin()
        self.assertEqual(c.read(self.root / "meta/campaign.json")["version"],
                         "sas-agent/evaluation-v1")

    def test_renamed_pipeline_tests_are_required_and_discoverable(self):
        self.assertIn("evaluation_pipeline", c.REQUIRED)
        path = c.ROOT / "tests/test_evaluation_pipeline.py"
        self.assertTrue(path.is_file())
        discovered = [p.stem for p in (c.ROOT / "tests").glob("test*.py")]
        self.assertIn(path.stem, discovered)
        report = self.report()
        self.assertTrue(c.suite_passed(report))
        report["executed"] = [name for name in report["executed"]
                              if not name.startswith("tests.test_evaluation_pipeline.")]
        report["count"] = len(report["executed"])
        self.assertFalse(c.suite_passed(report))

        components = c.components()
        for name in ("scripts/lib/evaluation_pipeline.py", "tests/test_evaluation_pipeline.py"):
            self.assertEqual(components[name], c.sha(c.ROOT / name))

    def test_evaluation_environment_flag(self):
        with mock.patch.dict(os.environ, {
            "CERTS_DIR": str(self.base / "certs"),
            "SAS_EVALUATION_PIPELINE": "0",
        }):
            env = c.environment(self.root, TAG, COMMIT)
        self.assertEqual(env["SAS_EVALUATION_PIPELINE"], "1")
        runner = (c.ROOT / "scripts/lib/run_campaign.sh").read_text()
        self.assertIn('"${SAS_EVALUATION_PIPELINE:-0}" == 1', runner)
        recovery = (c.ROOT / "tests/test_http_mtls_sqlite_recovery.py").read_text()
        self.assertIn('os.environ.get("SAS_EVALUATION_PIPELINE") == "1"', recovery)

    def test_default_host_lock_name(self):
        tree = ast.parse(Path(c.__file__).read_text())
        values = [node.value for node in tree.body if isinstance(node, ast.Assign)
                  and any(isinstance(t, ast.Name) and t.id == "HOST_LOCK" for t in node.targets)]
        self.assertEqual(len(values), 1)
        self.assertEqual(ast.literal_eval(values[0].args[0]), "/tmp/sas-agent-evaluation.lock")
        with c.exclusive(self.root, False):
            self.assertTrue((self.base / "host.lock").exists())


if __name__ == "__main__":
    unittest.main()
