"""Synthetic readiness polling sensitivity checks. No Docker daemon, certificates, sockets or real clocks."""

from __future__ import annotations

import argparse
import json
import random
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import httpx

from analysis import readiness_polling_sensitivity as analysis
from benchmarks.load import readiness_polling_sensitivity as b

IMAGE = "sha256:" + "a" * 64
VALID = {"registrationResponse": [{"response": {"responseCode": 0}, "cbsdId": "fcc_poll/sn_poll_001"}]}
SETTINGS = analysis.u.Settings(resamples=50, seed=20261227)


def attempt(slot, number=1):
    return dict(slot, run_id=f"{number:012x}", timestamp_utc="start", trace={}, admin_http=[],
                secondary_errors=[])


def success_trace(wait, *, first=False):
    probes = [] if first else [
        dict(start=10.11, end=10.14, ok=False, error="refused", sleep_after_sec=wait / 1000),
        dict(start=10.21, end=10.25, ok=False, error="HTTP 503", sleep_after_sec=wait / 1000),
    ]
    probes.append(dict(start=10.42, end=10.46, ok=True, error=None, sleep_after_sec=0.0))
    return dict(poll_interval_sec=wait / 1000, attempts=probes, success_start=10.42,
                success_end=10.46, last_failed_start=None if first else 10.21,
                last_failed_error=None if first else "HTTP 503",
                body={"startup": {"stages_ms": {"internal_total_ms": 123.4}}})


class DesignTests(unittest.TestCase):
    def test_80_unique_deployments_without_warmup(self):
        plan = b.design()
        self.assertEqual((plan["seed"], plan["warmup"]), (304242, 0))
        self.assertEqual(len(plan["schedule"]), 80)
        self.assertEqual(len({s["deployment_id"] for s in plan["schedule"]}), 80)
        self.assertEqual(set(plan["profile_sha256"]), {"cbrs_winnforum", "br_anatel_privativa"})

    def test_randomization_is_local_and_reproducible(self):
        state = random.getstate()
        self.assertEqual(b.schedule(), b.schedule())
        self.assertEqual(random.getstate(), state)

    def test_balanced_per_profile(self):
        for profile in b.PROFILES:
            first = [s["wait_ms"] for s in b.schedule() if s["profile_id"] == profile and s["position"] == 1]
            self.assertEqual((first.count(10), first.count(50)), (10, 10))

    def test_consecutive_pairs_and_alternating_profiles(self):
        slots = b.schedule()
        for i in range(0, 80, 2):
            low, high = slots[i:i + 2]
            self.assertEqual(low["profile_id"], high["profile_id"])
            self.assertEqual(low["block_id"], high["block_id"])
            self.assertEqual((low["position"], high["position"]), (1, 2))
            self.assertEqual({low["wait_ms"], high["wait_ms"]}, {10, 50})
            if i:
                self.assertNotEqual(low["profile_id"], slots[i - 1]["profile_id"])

    def test_historical_defaults_and_opt_in_local_only(self):
        self.assertEqual(b.c.POLL_INTERVAL_SEC, 0.05)
        with tempfile.TemporaryDirectory() as tmp, mock.patch.object(b.c.subprocess, "run") as run:
            run.return_value = SimpleNamespace(returncode=0, stdout="id")
            spec = dict(image=IMAGE, name="owned", host_port=123, certs_dir=Path(tmp))
            b.c.docker_run(b.c.DockerRunSpec(**spec))
            self.assertNotIn("--pull=never", run.call_args.args[0])
            run.reset_mock()
            b.c.docker_run(b.c.DockerRunSpec(**spec, pull_never=True, remove_existing=False))
            self.assertEqual(run.call_count, 1)
            self.assertIn("--pull=never", run.call_args.args[0])


class PollTests(unittest.TestCase):
    def poll(self, responses, wait=None):
        now = 0.0
        sleeps = []
        replies = iter(responses)

        def sleep(delay):
            nonlocal now
            sleeps.append(delay)
            now += delay

        def get(_url):
            nonlocal now
            now += 0.02
            return httpx.Response(next(replies), json={"startup": {"first": True}})

        trace = {}
        kwargs = {} if wait is None else {"poll_interval_sec": wait / 1000}
        with mock.patch.object(b.c, "time", SimpleNamespace(perf_counter=lambda: now, sleep=sleep)), \
                mock.patch.object(b.c.httpx, "Client") as client:
            client.return_value.__enter__.return_value.get.side_effect = get
            ok, count, _ = b.c.wait_http_200("https://unit/ready", None, 2.0, trace=trace,
                                            record_attempts=True, **kwargs)
            self.assertEqual(client.call_args.kwargs["timeout"], 2.0)
            client.return_value.__exit__.assert_called_once()
        self.assertTrue(ok)
        self.assertEqual(count, len(responses))
        return trace, sleeps

    def test_both_intervals_and_historical_default(self):
        for wait, expected in ((10, 0.01), (50, 0.05), (None, 0.05)):
            with self.subTest(wait=wait):
                trace, sleeps = self.poll([503, 503, 200], wait)
                self.assertEqual(sleeps, [expected, expected])
                self.assertEqual(trace["attempts"][-1]["sleep_after_sec"], 0)
                self.assertAlmostEqual(trace["attempts"][1]["start"], 0.02 + expected)

    def test_first_success_no_sleep_or_prior_failure(self):
        trace, sleeps = self.poll([200], 10)
        self.assertEqual(sleeps, [])
        self.assertIsNone(trace["last_failed_start"])
        self.assertEqual(trace["body"], {"startup": {"first": True}})


class MeasurementTests(unittest.TestCase):
    def measure(self, *, wait=10, first=False, timeout=False, responses=None, close_error=None):
        plan = b.design()
        slot = next(s for s in plan["schedule"] if s["wait_ms"] == wait)
        a = attempt(slot)
        times = iter([10.0, 10.1, 10.5, 10.51, 10.65, 10.66, 10.8, 10.81])
        if responses is None:
            responses = [httpx.Response(200), httpx.Response(200), httpx.Response(200, json=VALID)]

        def poll(url, ctx, limit, *, poll_interval_sec, trace, record_attempts):
            self.assertTrue(url.endswith("/ready"))
            self.assertEqual((limit, record_attempts, poll_interval_sec), (90, True, wait / 1000))
            trace.update(success_trace(wait, first=first))
            if timeout:
                trace["attempts"].pop()
                trace.update(success_start=None, success_end=None, body=None)
                return False, 2, "HTTP 503"
            return True, len(trace["attempts"]), None

        with mock.patch.object(b, "time", SimpleNamespace(perf_counter=lambda: next(times))), \
                mock.patch.object(b.c, "docker_run", return_value="container"), \
                mock.patch.object(b.c, "wait_http_200", side_effect=poll) as probe, \
                mock.patch.object(b.httpx, "Client") as factory:
            client = factory.return_value
            client.post.side_effect = responses
            client.close.side_effect = close_error
            b.measure(a, mock.sentinel.spec, None, plan)
            probe.assert_called_once()
            client.get.assert_not_called()
            return a, client

    def test_first_payload_and_historical_return_are_distinct(self):
        for wait in (10, 50):
            a, _ = self.measure(wait=wait)
            row, probes = b.derive(a)
            self.assertEqual(row["internal_total_ms"], 123.4)
            self.assertEqual(row["startup"], a["trace"]["body"]["startup"])
            self.assertAlmostEqual(row["cold_start_total_ms"], 500)
            self.assertAlmostEqual(row["ready_response_observed_ms"], 460)
            self.assertAlmostEqual(row["readiness_return_overhead_ms"], 40)
            self.assertEqual(len(probes), 3)

    def test_multiple_failures_period_window_and_sum(self):
        a, _ = self.measure()
        row, probes = b.derive(a)
        self.assertEqual((row["ready_poll_count"], row["failed_poll_count"]), (3, 2))
        self.assertAlmostEqual(row["successful_probe_duration_ms"], 40)
        self.assertAlmostEqual(row["probe_time_sum_ms"], 110)
        self.assertAlmostEqual(row["effective_probe_period_ms"], 155)
        self.assertAlmostEqual(row["observation_window_ms"], 250)
        self.assertAlmostEqual(row["last_failure_end_to_ready_ms"], 210)
        self.assertAlmostEqual(probes[0]["effective_probe_period_ms"], 100)
        self.assertIsNone(probes[-1]["effective_probe_period_ms"])
        self.assertEqual(probes[1]["error"], "HTTP 503")

    def test_no_previous_failure_is_not_zero(self):
        a, _ = self.measure(first=True)
        row, _ = b.derive(a)
        self.assertEqual(row["failed_poll_count"], 0)
        self.assertIsNone(row["observation_window_ms"])
        self.assertIsNone(row["effective_probe_period_ms"])

    def test_timeout_is_not_a_latency(self):
        a, client = self.measure(timeout=True)
        client.post.assert_not_called()
        row, _ = b.derive(a)
        self.assertTrue(row["retained"])
        self.assertEqual(row["outcome"], "readiness_timeout")
        self.assertEqual(row["failed_poll_count"], 2)
        for name in (*analysis.PRIMARY, "successful_probe_duration_ms"):
            self.assertIsNone(row[name])

    def test_monotonic_marks_and_admin_then_one_registration(self):
        a, client = self.measure()
        row, _ = b.derive(a)
        times = [row[k] for k in b.MARKS]
        self.assertEqual(times, sorted(times))
        self.assertEqual(row["outcome"], "success")
        self.assertEqual(row["sas_attempt"], 1)
        self.assertEqual([call.args[0].split("/")[-1] for call in client.post.call_args_list],
                         ["user_id", "fcc_id", "registration"])
        self.assertEqual(len(client.post.call_args.kwargs["json"]["registrationRequest"]), 1)
        self.assertAlmostEqual(row["administrative_preparation_ms"], 140)
        self.assertAlmostEqual(row["first_valid_sas_operation_ms"], 800)
        self.assertAlmostEqual(row["ready_to_first_valid_sas_ms"], 340)
        self.assertAlmostEqual(row["sas_request_latency_ms"], 140)
        self.assertAlmostEqual(row["response_validation_ms"], 10)
        a["t_sas_validated"] = 10.2
        with self.assertRaisesRegex(ValueError, "non-monotonic"):
            b.derive(a)

    def test_invalid_registration_responses(self):
        for body in (None, [], {}, {"registrationResponse": []},
                     {"registrationResponse": VALID["registrationResponse"] * 2},
                     {"registrationResponse": [{"response": {"responseCode": 0}}]},
                     {"registrationResponse": [{"response": {"responseCode": False}, "cbsdId": "x"}]},
                     {"registrationResponse": [{"response": {"responseCode": 0}, "cbsdId": " "}]},
                     {"registrationResponse": [{"response": {"responseCode": 0}, "cbsdId": "other"}]}):
            with self.subTest(body=body):
                self.assertEqual(b.registration_outcome(200, body), "invalid_response")

    def test_sas_failure_and_later_harness_error_preserve_readiness(self):
        for response, outcome in (
            (httpx.Response(200, content=b"invalid"), "invalid_response"),
            (httpx.Response(500, json=VALID), "http_failure"),
            (httpx.Response(200, json={"registrationResponse": [{"response": {"responseCode": 103}}]}),
             "sas_failure"),
        ):
            a, client = self.measure(responses=[httpx.Response(200), httpx.Response(200), response],
                                     close_error=RuntimeError("late"))
            self.assertEqual(client.post.call_count, 3)
            row, _ = b.derive(a)
            self.assertEqual(row["outcome"], outcome)
            self.assertTrue(row["secondary_errors"])
            self.assertTrue(row["retained"])
            self.assertEqual(row["cold_start_total_ms"], 500)
            self.assertIsNone(row["first_valid_sas_operation_ms"])
            self.assertIsNone(row["ready_to_first_valid_sas_ms"])

    def test_admin_failure_prevents_business_request(self):
        a, client = self.measure(responses=[httpx.Response(200), httpx.Response(403)])
        self.assertEqual(client.post.call_count, 2)
        self.assertEqual((a["stage"], a["outcome"]), ("fcc_id", "administrative_failure"))
        self.assertNotIn("sas_attempt", a)

    def test_registration_stage_requires_both_admin_responses(self):
        a, _ = self.measure()
        a.update(plan_sha256="frozen", admin_http=[200])
        slot = next(s for s in b.schedule() if s["deployment_id"] == a["deployment_id"])
        with self.assertRaisesRegex(ValueError, "preparation"):
            b.validate_attempt(a, {"plan_sha256": "frozen", "image_id": IMAGE}, slot)

    def test_invalid_json_constants_are_not_valid_registration(self):
        raw = json.dumps(VALID)[:-1] + ', "extra":NaN}'
        a, _ = self.measure(responses=[httpx.Response(200), httpx.Response(200),
                                       httpx.Response(200, content=raw)])
        self.assertEqual(a["outcome"], "invalid_response")
        self.assertIsNone(b.derive(a)[0]["first_valid_sas_operation_ms"])

    def test_wrong_response_order_or_sleep_rejected(self):
        a, _ = self.measure()
        a["trace"]["attempts"][-1]["sleep_after_sec"] = 0.05
        with self.assertRaisesRegex(ValueError, "probe"):
            b.derive(a)
        a["trace"]["attempts"][-1]["sleep_after_sec"] = 0.0
        a["trace"]["attempts"][1]["start"] = 10.12
        with self.assertRaisesRegex(ValueError, "probe"):
            b.derive(a)

    def test_transport_failure_retained_even_if_cleanup_fails(self):
        plan = dict(b.design(), image_id=IMAGE)
        a = attempt(plan["schedule"][0])

        def fail(record, *_):
            self.assertEqual(record["stage"], "preparation")
            self.assertEqual(record["thermal_sha256"], "hash")
            self.assertTrue(record["startup_utc"])
            record.update(t0=10.0, t_docker_return=10.1, container_id="container",
                          trace=success_trace(record["wait_ms"]), t_ready_wait_return=10.5,
                          stage="user_id", t_admin_start=10.51)
            raise httpx.ConnectError("mTLS")

        with mock.patch.object(b.c, "build_mtls_context") as context, \
                mock.patch.object(b.c, "wait_thermal_gate", return_value={"passed": True}) as gate, \
                mock.patch.object(b.c, "sha256_file", return_value="hash"), \
                mock.patch.object(b, "measure", side_effect=fail) as measure, \
                mock.patch.object(b, "cleanup", side_effect=RuntimeError("late")) as cleanup, \
                mock.patch.object(b.subprocess, "run",
                                  side_effect=AssertionError("subprocess forbidden")) as process:
            b.collect(a, Path("."), plan, Path("."))
        process.assert_not_called()
        context.assert_called_once_with(Path("."))
        gate.assert_called_once()
        measure.assert_called_once()
        record, spec, ctx, measured_plan = measure.call_args.args
        self.assertIs(record, a)
        self.assertEqual(spec.image, IMAGE)
        self.assertIs(ctx, context.return_value)
        self.assertIs(measured_plan, plan)
        cleanup.assert_called_once_with(a, capture=True)
        self.assertEqual(a["stage"], "user_id")
        self.assertEqual(a["error"], "ConnectError: mTLS")
        self.assertEqual(a["outcome"], "transport_failure")
        self.assertEqual(a["secondary_errors"], ["cleanup: RuntimeError: late"])
        self.assertTrue(b.retained(a))
        self.assertEqual(a["trace"], success_trace(a["wait_ms"]))
        row, probes = b.derive(a)
        self.assertEqual(row["cold_start_total_ms"], 500)
        self.assertAlmostEqual(row["ready_response_observed_ms"], 460)
        self.assertEqual(row["startup"], a["trace"]["body"]["startup"])
        self.assertTrue(probes[-1]["ok"])
        self.assertEqual(row["outcome"], "transport_failure")
        self.assertTrue(row["retained"])


class EvidenceTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.out = self.root / "campaign"
        design = b.design()
        hashes = {**design["scripts"], **{f"benchmarks/profiles/{p}.json": h
                                        for p, h in design["profile_sha256"].items()}}
        protocol = self.root / "meta/protocol_frozen.json"
        b.pv.save_json(protocol, dict(image_id=IMAGE, image_tag="image", host_commit="commit",
                                      script_sha256=hashes))
        self.body = dict(design, image_id=IMAGE, image_tag="image", commit="commit",
                         protocol_sha256=b.c.sha256_file(protocol))
        self.plan = b.pv.freeze(self.out, self.body)

    def record(self, number=1, index=0, *, preparation=False):
        a = attempt(self.plan["schedule"][index], number)
        a.update(plan_sha256=self.plan["plan_sha256"], finished_utc="end")
        if preparation:
            a.update(outcome="preparation_failure", stage="preparation")
        else:
            gate = self.out / "thermal" / f"{a['run_id']}.json"
            b.pv.save_json(gate, {"label": a["run_id"], "passed": True})
            a.update(thermal_sha256=b.c.sha256_file(gate), container_id=f"container-{number}",
                     observed_image_id=IMAGE, volume=f"volume-{number}", configuration_verified=True,
                     t0=10.0, t_docker_return=10.1, trace=success_trace(a["wait_ms"]),
                     t_ready_wait_return=10.5, t_admin_start=10.6, stage="user_id",
                     outcome="administrative_failure", admin_http=[403])
        b.pv.save_json(b.attempt_path(self.out, number, a["run_id"]), a)
        return a

    def test_manifest_and_history_keep_recoverable_attempt(self):
        attempts = [self.record(preparation=True), self.record(2)]
        b.persist(self.out, self.plan, attempts)
        _, manifest, history, rows = b.verify(self.out)
        self.assertEqual(history, attempts)
        self.assertEqual([r["retained"] for r in rows], [False, True])
        self.assertEqual(manifest["retained"], 1)
        self.assertFalse(manifest["collection_complete"])
        with self.assertRaisesRegex(ValueError, "incomplete"):
            b.verify(self.out, complete=True)

    def test_prepare_only_creates_no_attempts(self):
        args = argparse.Namespace(out_dir=self.root / "fresh", certs_dir=self.root, image="image",
                                  resume=False, prepare_only=True, verify_complete=False)
        with mock.patch.object(b, "build_plan", return_value=self.body), mock.patch.object(b, "collect") as collect:
            self.assertEqual(b.execute(args), 0)
            collect.assert_not_called()
        _, manifest, history, rows = b.verify(args.out_dir)
        self.assertFalse(manifest["collection_complete"])
        self.assertEqual((history, rows), ([], []))

    def test_all_slots_can_be_collected_without_functional_success(self):
        attempts = [self.record(i + 1, i) for i in range(80)]
        b.persist(self.out, self.plan, attempts)
        _, manifest, _, rows = b.verify(self.out, complete=True)
        self.assertTrue(manifest["collection_complete"])
        self.assertTrue(all(row["first_valid_sas_operation_ms"] is None for row in rows))
        self.assertTrue(all(row["cold_start_total_ms"] == 500 for row in rows))

    def test_assigned_profile_hash_bound_to_freeze(self):
        frozen = b.pv.read_json(self.root / "meta/protocol_frozen.json")
        frozen["script_sha256"]["benchmarks/profiles/cbrs_winnforum.json"] = "other"
        with self.assertRaisesRegex(ValueError, "profile"):
            b.check_hashes(frozen, self.plan)

    def test_reused_volume_rejected(self):
        first, second = self.record(), self.record(2, 1)
        second["volume"] = first["volume"]
        with self.assertRaisesRegex(ValueError, "reused volume"):
            b.consolidate(self.out, self.plan, [first, second])

    def test_explicit_resume_skips_measured_failure(self):
        first = self.record()
        b.persist(self.out, self.plan, [first])
        args = argparse.Namespace(out_dir=self.out, certs_dir=self.root, image="image", resume=True,
                                  prepare_only=False, verify_complete=False)

        def stop(a, *_):
            a.update(outcome="preparation_failure", stage="preparation", finished_utc="end")

        with mock.patch.object(b, "build_plan", return_value=self.body), \
                mock.patch.object(b, "collect", side_effect=stop) as collect, \
                mock.patch.object(b.c, "new_run_id", return_value="abcdefabcdef"), mock.patch("sys.stderr"):
            self.assertEqual(b.execute(args), 2)
            self.assertEqual(collect.call_args.args[0]["deployment_id"], self.plan["schedule"][1]["deployment_id"])
            args.resume = False
            with self.assertRaisesRegex(ValueError, "explicitly resume"):
                b.execute(args)
        self.assertEqual(b.verify(self.out)[2][0], first)

    def test_scientific_failure_cannot_be_replaced(self):
        with self.assertRaisesRegex(ValueError, "schedule"):
            b.persist(self.out, self.plan, [self.record(), self.record(2)])

    def test_wrong_image_and_configuration_rejected(self):
        for field, value in (("observed_image_id", "other"), ("configuration_verified", False)):
            a = self.record()
            a[field] = value
            with self.assertRaises(ValueError):
                b.validate_attempt(a, self.plan, self.plan["schedule"][0])

    def test_incompatible_plan_even_if_rehashed(self):
        changed = dict(self.body, seed=1)
        b.pv.save_json(self.out / "plan.json", dict(changed, plan_sha256=b.pv.digest(changed)))
        with self.assertRaisesRegex(ValueError, "incompatible"):
            b.verify(self.out)

    def test_tampered_csvs_rejected_before_statistics(self):
        b.persist(self.out, self.plan, [self.record()])
        for name in ("runs.csv", "probes.csv"):
            path = self.out / name
            original = path.read_bytes()
            path.write_bytes(original.replace(b"000000000001", b"000000000002", 1))
            with self.assertRaisesRegex(ValueError, name):
                analysis.analyze(self.out, SETTINGS)
            path.write_bytes(original)

    def test_trace_and_thermal_integrity(self):
        a = self.record()
        b.persist(self.out, self.plan, [a])
        a["trace"]["attempts"][0]["sleep_after_sec"] = 0.9
        with self.assertRaisesRegex(ValueError, "probe"):
            b.derive(a)
        (self.out / "thermal" / f"{a['run_id']}.json").write_text("{}")
        with self.assertRaisesRegex(ValueError, "thermal"):
            b.verify(self.out)

    def test_cleanup_checks_owner_and_uses_immutable_id(self):
        a = self.record()
        info = {"Name": f"/sas-poll-{a['run_id']}", "Id": a["container_id"],
                "Config": {"Labels": {b.OWNER: "other"}}}
        with mock.patch.object(b.subprocess, "run") as run:
            run.return_value = SimpleNamespace(returncode=0, stdout=json.dumps([info]))
            with self.assertRaisesRegex(ValueError, "unowned"):
                b.cleanup(a)
            self.assertEqual(run.call_count, 1)
            info["Config"]["Labels"][b.OWNER] = a["run_id"]
            run.return_value.stdout = json.dumps([info])
            b.cleanup(a)
            self.assertEqual(run.call_args.args[0], ["docker", "container", "rm", "-f", "-v", "container-1"])

    def test_no_overwrite_or_writes_inside_evidence(self):
        with mock.patch.object(analysis, "analyze") as analyze, mock.patch("sys.stderr"):
            for out in (self.out, self.out / "analysis", b.ROOT / "evidence/experiments/new"):
                args = ["--campaign", str(self.out), "--out-dir", str(out)]
                self.assertEqual(analysis.main(args), 2)
            analyze.assert_not_called()

    def test_admin_failure_contributes_to_readiness_only(self):
        b.persist(self.out, self.plan, [self.record()])
        with mock.patch.object(b.c, "git_snapshot", return_value={"commit": "analysis"}):
            result = analysis.analyze(self.out, SETTINGS)
        observed = [r for r in result["functional_outcomes"] if r["observed"]]
        self.assertEqual([(r["successes"], r["failures"]) for r in observed], [(1, 0), (0, 1)])
        self.assertEqual(observed[0]["missing"], 19)
        self.assertIsNotNone(observed[0]["wilson_low"])


class StatisticsTests(unittest.TestCase):
    def setUp(self):
        self.plan = b.design()
        self.runs = []
        for i, slot in enumerate(self.plan["schedule"]):
            # Profile-specific differences with a deliberate order effect.
            diff = 4 if slot["order"] == "10-50" else -2
            if slot["profile_id"] == "br_anatel_privativa":
                diff = 10
            value = 100 + (diff if slot["wait_ms"] == 50 else 0)
            self.runs.append(dict(slot, run_id=str(i), verified=True, retained=True, outcome="success",
                                  **{metric: value for metric in analysis.METRICS}))

    def test_pairing_order_and_profiles(self):
        report = analysis.summarize(self.plan, self.runs[::-1], SETTINGS)
        cbrs, br = [r for r in report["paired_effects"] if r["metric"] == "cold_start_total_ms"]
        self.assertEqual(cbrs["eligible"], 20)
        self.assertEqual((cbrs["median_difference_10-50"], cbrs["median_difference_50-10"]), (4, -2))
        self.assertEqual(cbrs["median_difference"], 1)
        self.assertEqual(br["median_difference"], 10)
        self.assertAlmostEqual(br["median_relative_reduction"], 10 / 110)

    def test_deterministic_bootstrap_of_blocks_not_probes(self):
        state = random.getstate()
        self.assertEqual(analysis.SETTINGS, analysis.u.Settings(20000, 20261227, 0.95))
        first = analysis.summarize(self.plan, self.runs, SETTINGS)
        self.assertEqual(first, analysis.summarize(self.plan, self.runs, SETTINGS))
        self.assertEqual(random.getstate(), state)
        for r in first["paired_effects"]:
            self.assertEqual((r["planned"], r["eligible"]), (20, 20))

    def test_zero_or_missing_denominator(self):
        self.assertEqual(analysis.contrast(1, 0), (-1, None))
        self.assertEqual(analysis.contrast(1, None), (None, None))
        self.assertEqual(analysis.contrast(0, 1), (1, 1))

    def test_missing_arm_and_unverified_image(self):
        self.runs[1]["verified"] = False
        report = analysis.summarize(self.plan, self.runs[1:2], SETTINGS)
        self.assertTrue(all(r["eligible"] == 0 for r in report["paired_effects"]))
        self.assertTrue(all(r["median"] is None for r in report["treatment_statistics"]))
        self.assertTrue(all(r["proportion"] is None for r in report["functional_outcomes"]))

    def test_extreme_valid_value_retained(self):
        self.runs[0]["cold_start_total_ms"] = 999999
        report = analysis.summarize(self.plan, self.runs, SETTINGS)
        self.assertEqual(max(r["max"] for r in report["treatment_statistics"]), 999999)


if __name__ == "__main__":
    unittest.main()
