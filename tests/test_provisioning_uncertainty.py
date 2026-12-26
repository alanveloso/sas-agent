"""Synthetic, offline checks for deployment-level uncertainty and margin sensitivity."""

from __future__ import annotations

import copy
import math
import random
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from analysis import provisioning_uncertainty as u
from tests.test_provisioning_validation import capture_for, row

SETTINGS = u.Settings(resamples=100, seed=42)


def calibration():
    return [
        row(k_containers=k, run_id=f"cal-{k}", load_wall_sec=t, device_seed=1000,
            ram_peak_mb_sum=k * 100)
        for k, t in zip((1, 2, 3, 5, 10, 15), (2.1, 1.7, 1.4, 1.3, 1.21, 1.19))
    ]


def detail(**changes):
    source = row(**changes)
    evaluated = u.pv.evaluate_run(source)
    return {
        "image_verification_status": source["image_verification_status"],
        "complete": evaluated["complete"], "overall": evaluated["overall"],
        "functional_failure": evaluated["functional_failure"],
        **u.prefixed("value", evaluated["values"]),
        **u.prefixed("constraint", evaluated["constraints"]),
    }


def pairs(block, reference, comparison, **changes):
    common = {"population_sha256": f"hash-{block}", "commit": "test", "repeat": block}
    a = row(**common, run_id=f"a{block}", load_wall_sec=reference)
    b = row(**common, run_id=f"b{block}", k_containers=1, load_wall_sec=comparison)
    b.update(changes)
    return u.validation.compare(u.PHASE, f"b{block:02d}", a, b if comparison is not None else None, 1)


def effect(entries):
    return next(p for p in u.paired_effects(entries, SETTINGS)
                if p["metric"] == "provisioning_sec" and p["comparison_k"] == 1)


class EstimationTests(unittest.TestCase):
    def test_group_order_does_not_change_draws_or_global_rng(self):
        state = random.getstate()
        values = [1, 2, 3, 6, 9, 10, 100]
        first = u.median_interval(values, "k3", SETTINGS)
        u.median_interval(values, "k1", SETTINGS)
        self.assertEqual(first, u.median_interval(values, "k3", SETTINGS))
        self.assertEqual(random.getstate(), state)
        self.assertEqual(u.Settings(), u.Settings(20000, 20261226, 0.95))

    def test_bootstrap_resamples_deployments_not_batches_or_devices(self):
        rows = [detail(grant_batch_latency_p95_ms=x, grant_batch_count=15) for x in (10, 20, 9000)]
        with mock.patch.object(u.random, "Random", return_value=mock.Mock(wraps=random.Random(0))) as generator:
            report = u.configuration(3, "grant_batch_p95_ms", rows, 20, SETTINGS)
            draws = generator.return_value.choices
            self.assertEqual(draws.call_count, SETTINGS.resamples)
            draws.assert_called_with([10, 20, 9000], k=3)
        self.assertEqual(report["eligible"], 3)
        self.assertEqual(report["median"], 20)
        self.assertEqual(report["max"], 9000)
        self.assertLess(report["worst_absolute_margin"], 0)
        self.assertGreater(report["median_relative_margin"], 0)

    def test_quantile_convention_and_sample_sd(self):
        report = u.describe([1, 2, 3, 4], "group", SETTINGS)
        self.assertEqual((report["q1"], report["q3"], report["iqr"]), (1.75, 3.25, 1.5))
        self.assertAlmostEqual(report["sample_sd"], (5 / 3) ** 0.5)
        self.assertAlmostEqual(u.quantile([0, 100], 0.025), 2.5)

    def test_empty_singleton_and_constant_samples(self):
        for values in ([], [10]):
            report = u.describe(values, "small", SETTINGS)
            self.assertIsNone(report["ci_low"])
            self.assertIsNone(report["ci_high"])
            self.assertIsNone(report["sample_sd"])
            self.assertEqual(report["ci_status"], "insufficient_units")
        report = u.describe([5] * 20, "constant", SETTINGS)
        self.assertEqual(report["ci_status"], "degenerate_constant_sample")
        self.assertEqual((report["ci_low"], report["ci_high"]), (5, 5))

    def test_missing_incomplete_and_excluded_are_not_zero(self):
        rows = [
            detail(ram_peak_mb_sum=0, ram_after_load_mb_sum=201),
            detail(ram_peak_mb_sum="", ram_after_load_mb_sum=None),
            detail(load_complete=False), detail(image_verification_status="mismatch"),
            detail(exit_code=1, devices_ok=1499, devices_failed=1),
        ]
        result = u.configuration(3, "memory_mb", rows, 6, SETTINGS)
        self.assertEqual((result["observed"], result["eligible"], result["median"]), (5, 1, 201))
        self.assertEqual(result["missing"], 2)
        self.assertEqual(result["excluded"], 3)
        self.assertEqual(result["exclusion_reasons"], {
            "image_mismatch": 1, "functional_failure": 1, "incomplete_deployment": 1,
        })
        self.assertEqual(u.decision(rows[2], "memory_mb"), "inconclusive")
        self.assertEqual(u.decision(rows[3], "simultaneous"), "excluded")
        self.assertEqual(u.decision(rows[4], "simultaneous"), "functional_failure")

    def test_paired_bootstrap_preserves_association_even_over_budget(self):
        entries = pairs(1, 1, 2) + pairs(2, 50, 51) + pairs(3, 200, 201)
        result = effect(entries)
        self.assertEqual(result["eligible"], 3)
        self.assertEqual(result["difference_ci_low"], 1)
        self.assertEqual(result["difference_ci_high"], 1)
        self.assertEqual(result["difference_iqr"], 0)
        self.assertEqual(result, effect(list(reversed(entries))))

    def test_median_of_paired_reductions_is_not_ratio_of_medians(self):
        result = effect(pairs(1, 1, 2) + pairs(2, 9, 10) + pairs(3, 2, 100))
        self.assertEqual(result["median_relative_reduction"], 0.5)
        self.assertEqual(result["median_difference"], 1)
        self.assertNotEqual(result["median_relative_reduction"], (10 - 2) / 10)

    def test_paired_resampling_draws_the_same_blocks_for_both_effects(self):
        entries = pairs(1, 6, 3) + pairs(2, 4, 8) + pairs(3, 1, 4)
        result = effect(entries)
        rng = random.Random(f"{SETTINGS.seed}:{result['stream']}")
        blocks = [(6, 3), (4, 8), (1, 4)]
        differences, reductions = [], []
        for _ in range(SETTINGS.resamples):
            sample = rng.choices(blocks, k=3)
            differences.append(u.stats.median([b - a for a, b in sample]))
            reductions.append(u.stats.median([(b - a) / b for a, b in sample]))
        for key, values in (("difference", differences), ("reduction", reductions)):
            self.assertAlmostEqual(result[f"{key}_ci_low"], u.quantile(sorted(values), 0.025))
            self.assertAlmostEqual(result[f"{key}_ci_high"], u.quantile(sorted(values), 0.975))
        self.assertLess(result["difference_ci_low"], 0)

    def test_incomplete_missing_wrong_image_and_zero_comparison(self):
        entries = (pairs(1, 1, None) + pairs(2, 1, 2, load_complete=False)
                   + pairs(3, 1, 2, image_id="other", expected_image_id="other",
                           observed_image_ids=["other"]) + pairs(4, 1, 0))
        result = effect(entries)
        self.assertEqual((result["planned"], result["ineligible"]), (4, 4))
        self.assertIsNone(result["median_relative_reduction"])
        reasons = result["ineligibility_by_block"]
        self.assertIn("comparison_missing", reasons["b01"])
        self.assertIn("load_incomplete", reasons["b02"])
        self.assertIn("image_id_mismatch_or_unverified", reasons["b03"])

    def test_wilson_extremes_and_empty(self):
        self.assertEqual(u.stats.wilson(0, 0), (None, None))
        low, high = u.stats.wilson(0, 20)
        self.assertEqual(low, 0)
        self.assertAlmostEqual(high, 0.161125, places=5)
        low, high = u.stats.wilson(20, 20)
        self.assertAlmostEqual(low, 0.838875, places=5)
        self.assertEqual(high, 1)

    def test_wilson_intermediate(self):
        lo, hi = u.stats.wilson(5, 10)
        self.assertAlmostEqual(lo, 0.236593, places=5)
        self.assertAlmostEqual(hi, 0.763407, places=5)

    def test_coverage_bounds_and_conclusive_denominator(self):
        result = u.binary(["pass", "pass", "functional_failure", "fail",
                           "inconclusive", "excluded"], 8, SETTINGS)
        self.assertEqual(result["conclusive"], 4)
        self.assertEqual(result["missing"], 2)
        self.assertEqual(result["proportion"], 0.5)
        self.assertEqual(result["coverage"], 0.5)
        self.assertEqual(result["observed_coverage"], 0.75)
        self.assertEqual((result["descriptive_lower"], result["descriptive_upper"]), (0.25, 0.75))
        self.assertEqual(result["wilson_low"], u.stats.wilson(2, 4)[0])
        for states in ([], ["inconclusive"]):
            result = u.binary(states, 20, SETTINGS)
            self.assertIsNone(result["proportion"])
            self.assertIsNone(result["wilson_high"])
            self.assertEqual(result["coverage"], 0)
            self.assertEqual(result["descriptive_upper"], 1)

    def test_persistence_and_functional_outcomes_remain_distinct(self):
        unknown = detail(persistence_verified=None)
        self.assertEqual(u.decision(unknown, "simultaneous"), "inconclusive")
        self.assertEqual(u.decision(unknown, "functional"), "pass")
        failed = detail(persistence_verified=False)
        self.assertEqual(u.decision(failed, "persistence"), "fail")
        self.assertEqual(u.decision(failed, "simultaneous"), "fail")

    def test_no_observations_or_conclusive_outcomes(self):
        result = u.configuration(3, "startup_sec", [], 20, SETTINGS)
        self.assertEqual(result["missing"], 20)
        self.assertIsNone(result["median"])
        self.assertIsNone(result["worst_relative_margin"])
        self.assertIsNone(u.binary([], 0, SETTINGS)["descriptive_upper"])


class GrantTests(unittest.TestCase):
    def setUp(self):
        self.slot = {
            "deployment_id": "b01_k3", "block_id": "b01", "k_containers": 3, "repeat": 1,
            "population_sha256": "same", "devices_per_instance": [500] * 3, "total_devices": 1500,
        }
        self.plan = {"load": {"grant_batch_max": 100}, "schedule": [self.slot]}
        self.run = {**self.slot, "run_id": "retained", "grant_batch_count": "15",
                    "grant_batch_latency_p95_ms": "15.1235"}
        self.batches = [
            {**self.slot, "run_id": "retained", "worker_id": i // 5, "batch_index": i % 5,
             "items": 100, "latency_ms": i + 1.123456, "http_status": 200}
            for i in range(15)
        ]

    def audit(self, batches):
        return u.grant_audit([self.run], batches, self.plan, {"retained"})[0]

    def test_nearest_rank_maximum_rounding_and_attempt_filter(self):
        retry = {**self.batches[0], "run_id": "retry", "latency_ms": 99999}
        result = self.audit([retry, *self.batches])
        self.assertEqual(result["observed_batches"], 15)
        self.assertEqual(result["rank"], 15)
        self.assertTrue(result["p95_equals_max"])
        self.assertEqual(result["raw_check"], "verified")
        self.assertTrue(result["p95_equals_max_expected"])
        self.assertTrue(result["p95_equals_max_empirically_verified"])
        with self.assertRaisesRegex(ValueError, "grant_batches.csv is missing"):
            self.audit(None)

    def test_no_grant_batches_does_not_claim_empirical_p95_verification(self):
        self.run.update(grant_batch_count="0", grant_batch_latency_p95_ms="")
        for batches in (None, []):
            with self.subTest(batches=batches):
                result = u.grant_audit([self.run], batches, self.plan, set())[0]
                self.assertEqual(result["raw_check"], "no_batches")
                self.assertIsNone(result["recorded_p95_ms"])
                self.assertIsNone(result["recomputed_p95_ms"])
                self.assertIsNone(result["observed_max_ms"])
                self.assertIsNone(result["p95_equals_max"])
                self.assertIsNone(result["p95_equals_max_expected"])
                self.assertFalse(result["p95_equals_max_empirically_verified"])

    def test_inconsistent_batches_rejected(self):
        for change in ({"latency_ms": 88}, {"items": 99}, {"block_id": "b02"},
                       {"batch_index": 0}, {"http_status": 500}):
            with self.subTest(change=change), self.assertRaises(ValueError):
                self.audit([*self.batches[:-1], {**self.batches[-1], **change}])
        with self.assertRaises(ValueError):
            self.audit(self.batches[:-1])


class MarginTests(unittest.TestCase):
    def test_predefined_limits_and_full_candidate_set(self):
        choices = u.select_margins(calibration())
        self.assertEqual([c["effective_limit_sec"] for c in choices],
                         [1.5, 1.425, 1.35, 1.275, 1.2])
        self.assertEqual([c["selected_k"] for c in choices], [3, 3, 5, 10, 15])
        self.assertEqual(u.pv.LIMITS["provisioning_sec"], 1.5)

    def test_one_bad_repeat_disqualifies_and_infeasible_is_not_forced(self):
        rows = calibration()
        rows.append(row(k_containers=3, repeat=2, load_wall_sec=1.6))
        self.assertEqual(u.select_margins(rows)[0]["selected_k"], 5)
        for r in rows:
            r["ram_peak_mb_sum"] = 2049
        for choice in u.select_margins(rows):
            self.assertIsNone(choice["selected_k"])
            self.assertEqual(choice["feasibility"], "infeasible")

    def test_validation_cannot_select_k(self):
        rows = calibration()
        rows.append(row(phase=u.PHASE, k_containers=1, load_wall_sec=0.01))
        with self.assertRaisesRegex(ValueError, "only historical"):
            u.select_margins(rows)

    def test_operational_vs_internal_and_no_extrapolation(self):
        choices = u.select_margins(calibration())
        rows = [detail(load_wall_sec=1.45)]
        intervals = [u.configuration(3, m, rows, 20, SETTINGS) for m in u.METRICS]
        with mock.patch.object(u.selection, "select", side_effect=AssertionError):
            output = u.validate_margins(choices, {3: rows}, intervals, [], SETTINGS)
        self.assertEqual(output[1]["original_successes"], 1)
        self.assertEqual(output[1]["effective_violations"], 1)
        self.assertEqual(output[0]["validation_group"], output[1]["validation_group"])
        self.assertEqual(output[1]["original_conclusive"], 1)
        self.assertLess(output[1]["effective_worst_absolute_margin"], 0)
        self.assertEqual(output[-1]["validation"], "not_independently_validated")
        self.assertNotIn("original_successes", output[-1])


class ColdStartTests(unittest.TestCase):
    def setUp(self):
        self.manifest = {"experiment": "unified_coldstart", "n": 30, "warmup": 0,
                         "profiles": ["a.json", "b.json"]}
        self.rows = [
            {"profile_id": p, "repeat": i, "order_in_block": order, "run_id": f"{p}-{i}",
             "exit_code": "0", "cold_start_total_ms": i * order, "ready_poll_count": 30}
            for i in range(1, 31) for order, p in enumerate(("a", "b"), 1)
        ]

    def test_one_deployment_per_repeat_and_profile(self):
        a, b = u.coldstart(self.rows, self.manifest, SETTINGS)
        self.assertEqual((a["eligible"], b["eligible"]), (30, 30))
        self.assertEqual((a["p95_rank"], a["p95"], b["p95"]), (29, 29, 58))
        self.assertEqual((a["upper_tail_from_rank"], a["strictly_above_p95"]), (2, 1))
        self.rows[0]["exit_code"] = 1
        a, b = u.coldstart(self.rows, self.manifest, SETTINGS)
        self.assertEqual((a["eligible"], b["eligible"]), (29, 30))

    def test_duplicate_run_or_slot_is_rejected(self):
        for change in ({"run_id": "b-1"}, {"repeat": 2}):
            with self.subTest(change=change), self.assertRaises(ValueError):
                u.coldstart([{**self.rows[0], **change}, *self.rows[1:]], self.manifest, SETTINGS)


class OfflineCampaignTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        self.campaign = root / "campaign"
        self.output = root / "output"
        cal = root / "container_concurrency_runs.csv"
        cal_meta = root / "container_concurrency_manifest.json"
        selected = root / "selection.json"
        cold = root / "unified_coldstart_runs.csv"
        for module, name, value in (
            (u.validation, "CALIBRATION", cal), (u.pv, "SELECTION", selected), (u, "COLD", cold),
            (u, "git_snapshot", lambda _: {"commit": "analysis"}),
        ):
            patcher = mock.patch.object(module, name, value)
            patcher.start()
            self.addCleanup(patcher.stop)
        rows = calibration()
        u.pv.write_csv(cal, rows, list(rows[0]))
        u.pv.save_json(cal_meta, {})
        u.pv.save_json(selected, {"selected": {"k_containers": 3}})
        u.pv.write_csv(cold, [], ["run_id", "profile_id"])
        u.pv.save_json(cold.with_name("unified_coldstart_manifest.json"), {
            "experiment": "unified_coldstart", "profiles": ["a.json"], "n": 30, "warmup": 0,
            "definition": {"cold_start_total_ms": "synthetic"},
        })
        schedule = [
            {"deployment_id": f"b{i:02d}_k{k}", "block_id": f"b{i:02d}", "repeat": i,
             "k_order_in_block": pos, "k_containers": k, "device_seed": 204242 + 1000 * i,
             "devices_per_instance": [1500 // k] * k, "total_devices": 1500,
             "population_sha256": f"population-{i}"}
            for i in range(1, 21) for pos, k in enumerate((1, 3, 5), 1)
        ]
        self.plan = u.pv.freeze(self.campaign, {
            "campaign_id": u.pv.CAMPAIGN, "phase": u.PHASE, "scenario": "A", "total_devices": 1500,
            "k_values": [1, 3, 5], "repeats": 20, "planned_deployments": 60, "base_seed": 204242,
            "population_mode": "fixed_total", "persistence": {"mode": u.pv.PERSISTENCE},
            "load": {"grant_batch_max": 100}, "limits": u.pv.LIMITS, "recalibration_allowed": False,
            "population_sha256_by_block": {str(i): f"population-{i}" for i in range(1, 21)},
            "calibration": {"runs_sha256": u.sha256_file(cal), "selection_sha256": u.sha256_file(selected),
                            "manifest_sha256": u.sha256_file(cal_meta), "selected_k": 3},
            "schedule": schedule,
        })
        self.args = ["--campaign", str(self.campaign), "--out-dir", str(self.output),
                     "--resamples", "25", "--seed", "101"]

    def add_run(self, index):
        slot = self.plan["schedule"][index]
        k = slot["k_containers"]
        rid = f"test-{index}"
        capture = capture_for(rid, k)
        capture["grant_batches"] = [
            {"worker_id": i // (15 // k), "batch_index": i % (15 // k),
             "latency_ms": 100, "items": 100, "http_status": 200} for i in range(15)
        ]
        verification = u.pv.image_verification(capture, k, "sha256:synthetic", rid)
        run = row(**slot, **verification, run_id=rid, commit="test", phase=u.PHASE,
                  campaign_id=u.pv.CAMPAIGN, grant_batch_count=15, load_wall_sec=0.5,
                  ram_peak_mb_sum=100 * k, ram_after_load_mb_sum=90 * k)
        u.pv.save_json(self.campaign / "attempts" / f"{index}.json", {
            **slot, **verification, "commit": "test", "run_id": rid, "status": "completed",
            "capture": capture, "row": run, "plan_sha256": self.plan["plan_sha256"],
        })
        u.pv.save_json(self.campaign / "container_concurrency_manifest.json", {
            "image": {"id": "sha256:synthetic"}, "git": {"commit": "test"},
            "plan_sha256": self.plan["plan_sha256"], "status": "incomplete",
        })
        u.pv.persist(self.campaign, self.plan)

    def test_partial_campaign_uses_only_retained_validation_deployments(self):
        for i in range(3):
            self.add_run(i)
        self.assertEqual(u.main(self.args), 0)
        report = u.pv.read_json(self.output / "provisioning_uncertainty.json")
        self.assertFalse(report["collection_complete"])
        self.assertEqual(report["experimental_seed"], 204242)
        self.assertEqual(report["bootstrap"]["seed"], 101)
        self.assertIn("campaign/attempts/0.json", report["input_sha256"])
        self.assertEqual(len(report["configuration_intervals"]), 12)
        self.assertEqual(len(report["constraint_compliance"]), 21)
        for summary in report["configuration_intervals"]:
            self.assertEqual((summary["eligible"], summary["planned"]), (1, 20))
        for pair in report["paired_effects"]:
            self.assertEqual((pair["eligible"], pair["planned"]), (1, 20))
        margins = report["safety_margin_sensitivity"]
        self.assertEqual(margins[0]["selected_k"], 3)  # K=1 is faster than the budget in validation.
        self.assertEqual(margins[2]["median_paired_memory_increment_vs_k3_mb"], 200)
        for name in u.TABLES:
            self.assertTrue((self.output / f"{name}.csv").is_file())

    def test_missing_campaign_runs_remain_unknown(self):
        report = u.analyze(self.campaign, SETTINGS)
        self.assertTrue(all(r["missing"] == 20 for r in report["constraint_compliance"]))
        self.assertTrue(all(r["eligible"] == 0 for r in report["paired_effects"]))

    def test_consolidated_csv_tampering_is_rejected_by_provisioning_validation(self):
        self.add_run(1)
        path = self.campaign / "container_concurrency_runs.csv"
        path.write_text(path.read_text().replace("test-1", "changed"))
        with self.assertRaisesRegex(ValueError, "consolidated CSV"):
            u.analyze(self.campaign, SETTINGS)

    def grant_rows(self):
        return u.read_csv(self.campaign / "grant_batches.csv")

    def write_grants(self, rows):
        u.pv.write_csv(self.campaign / "grant_batches.csv", rows, u.pv.GRANT_BATCH_FIELDS)

    def attempt(self, index=0):
        return u.pv.read_json(self.campaign / "attempts" / f"{index}.json")

    def save_attempt(self, attempt, index=0):
        u.pv.save_json(self.campaign / "attempts" / f"{index}.json", attempt)
        u.pv.persist(self.campaign, self.plan)

    def set_batches(self, latencies, index=0, *, failed_status=None, failure=False):
        attempt = self.attempt(index)
        batches = attempt["capture"]["grant_batches"]
        if failure:
            batches = batches[:len(latencies) + (1 if failed_status is not None else 0)]
        for batch, latency in zip(batches, latencies):
            batch["latency_ms"] = latency
        if failed_status is not None:
            batches[len(latencies)]["http_status"] = failed_status
        attempt["capture"]["grant_batches"] = batches
        run = attempt["row"]
        run.update(
            grant_batch_count=len(latencies),
            grant_batch_latency_p95_ms=round(sorted(latencies)[math.ceil(0.95 * len(latencies)) - 1], 4)
            if latencies else "",
        )
        if failure:
            ok = 100 * len(latencies)
            failed = 100 if failed_status is not None else 0
            run.update(
                devices_ok=ok, devices_failed=failed, devices_unaccounted=1500 - ok - failed,
                grant_attempted=ok + failed, grant_success=ok, grant_failed=failed,
                exit_code=1, load_complete=False, system_failure=True,
                failure_class="measured_system", status="incomplete",
            )
            attempt.update(status="incomplete", system_failure=True, failure_class="measured_system")
        self.save_attempt(attempt, index)
        return attempt

    def finish_campaign(self):
        retained = u.pv.retained_runs(self.plan, u.pv.load_attempts(self.campaign))
        path = self.campaign / "container_concurrency_manifest.json"
        manifest = u.pv.read_json(path)
        manifest.update(
            status="completed",
            run_ids=[retained[d["deployment_id"]]["run_id"] for d in self.plan["schedule"]],
        )
        u.pv.save_json(path, manifest)

    def assert_integrity_error(self, pattern):
        with mock.patch.object(u, "configuration", wraps=u.configuration) as calculate:
            with self.assertRaisesRegex(ValueError, pattern):
                u.analyze(self.campaign, SETTINGS)
            calculate.assert_not_called()
        with mock.patch("sys.stderr") as stderr:
            self.assertEqual(u.main(self.args), 2)
            self.assertTrue(stderr.write.called)
        self.assertFalse(self.output.exists())

    def functional(self, report, k=1):
        return next(r for r in report["constraint_compliance"]
                    if r["k_containers"] == k and r["constraint"] == "functional")

    def test_completed_campaign_requires_raw_grant_csv(self):
        for i in range(60):
            self.add_run(i)
            self.set_batches([], i, failure=True)
        self.finish_campaign()
        report = u.analyze(self.campaign, SETTINGS)
        self.assertTrue(report["collection_complete"])
        self.assertEqual(self.grant_rows(), [])
        (self.campaign / "grant_batches.csv").unlink()
        self.assert_integrity_error("completed campaign requires raw Grant evidence")

    def test_partial_campaign_without_deployments_allows_missing_raw_csv(self):
        self.assertFalse((self.campaign / "grant_batches.csv").exists())
        report = u.analyze(self.campaign, SETTINGS)
        self.assertFalse(report["collection_complete"])
        self.assertEqual(report["grant_batches_by_run"], [])
        self.assertTrue(all(r["median"] is None for r in report["configuration_intervals"]))
        self.assertNotIn("campaign/grant_batches.csv", report["input_sha256"])

    def test_retained_batches_require_raw_csv(self):
        self.add_run(0)
        (self.campaign / "grant_batches.csv").unlink()
        self.assert_integrity_error("missing for retained attempts")

    def test_intermediate_latency_change_is_detected_when_maximum_is_unchanged(self):
        self.add_run(0)
        self.set_batches([10.0 + i for i in range(15)])
        rows = self.grant_rows()
        rows[7]["latency_ms"] = "17.000001"
        self.write_grants(rows)
        self.assertEqual(max(float(r["latency_ms"]) for r in rows), 24.0)
        self.assert_integrity_error("latency_ms differs from original attempt")

    def test_missing_raw_grant_batch_is_rejected(self):
        self.add_run(0)
        self.write_grants(self.grant_rows()[1:])
        self.assert_integrity_error("missing 1 Grant batch")

    def test_additional_raw_grant_batch_is_rejected(self):
        self.add_run(0)
        self.set_batches([10.0, 20.0], failure=True)
        rows = self.grant_rows()
        rows.append({**rows[-1], "batch_index": "2"})
        self.write_grants(rows)
        self.assert_integrity_error("additional Grant batch")

    def test_duplicate_raw_grant_batch_is_rejected(self):
        self.add_run(0)
        rows = self.grant_rows()
        self.write_grants([*rows, dict(rows[0])])
        self.assert_integrity_error("duplicate Grant batch")

    def test_changed_raw_grant_fields_are_rejected(self):
        self.add_run(0)
        original = self.grant_rows()
        for field, value in (
            ("http_status", "201"), ("http_status", "500"),
            ("deployment_id", "b01_k3"), ("block_id", "b02"),
            ("k_containers", "3"), ("image_verification_status", "unavailable"),
            ("items", "99"),
        ):
            with self.subTest(field=field, value=value):
                rows = copy.deepcopy(original)
                rows[0][field] = value
                self.write_grants(rows)
                self.assert_integrity_error(f"{field} differs from original attempt")

    def test_unknown_raw_grant_attempt_is_rejected(self):
        self.add_run(0)
        rows = self.grant_rows()
        rows.append({**rows[0], "run_id": "unknown"})
        self.write_grants(rows)
        self.assert_integrity_error("unknown attempt")

    def test_corrupted_raw_grant_csv_is_rejected(self):
        self.add_run(0)
        path = self.campaign / "grant_batches.csv"
        original = path.read_bytes()
        for content, pattern in (
            (b"", "invalid or missing Grant CSV header"),
            (original + b"truncated,row\n", "incorrect number of columns"),
            (original + b"\xff\n", "corrupted Grant CSV"),
        ):
            with self.subTest(pattern=pattern):
                path.write_bytes(content)
                self.assert_integrity_error(pattern)

    def test_removed_original_batches_are_not_treated_as_absence(self):
        self.add_run(0)
        attempt = self.attempt()
        attempt["capture"]["grant_batches"] = []
        self.save_attempt(attempt)
        self.assert_integrity_error("original attempt records 0 successful Grant batches")

    def test_previous_attempts_are_preserved_for_audit_only(self):
        self.add_run(0)
        current = self.attempt()
        previous = copy.deepcopy(current)
        previous.update(run_id="previous", status="incomplete", failure_class="harness")
        previous["capture"] = capture_for("previous", 1)
        previous["capture"]["grant_batches"] = [
            {**current["capture"]["grant_batches"][0], "latency_ms": 99999.0}
        ]
        previous["row"].update(
            run_id="previous", exit_code=2, load_complete=False,
            devices_ok=100, devices_failed=0, devices_unaccounted=1400,
            grant_attempted=100, grant_success=100, grant_failed=0,
            grant_batch_count=1, grant_batch_latency_p95_ms=99999.0,
            failure_class="harness", status="incomplete",
        )
        verification = u.pv.image_verification(previous["capture"], 1, "sha256:synthetic", "previous")
        previous.update(verification)
        previous["row"].update(verification)
        u.pv.save_json(self.campaign / "attempts" / "0-previous.json", previous)
        u.pv.persist(self.campaign, self.plan)
        path = self.campaign / "grant_batches.csv"
        before = path.read_bytes()

        report = u.analyze(self.campaign, SETTINGS)
        self.assertEqual([r["run_id"] for r in report["grant_batches_by_run"]], ["test-0"])
        self.assertEqual(report["grant_batches_by_run"][0]["observed_max_ms"], 100.0)
        grant = next(r for r in report["configuration_intervals"]
                     if r["k_containers"] == 1 and r["metric"] == "grant_batch_p95_ms")
        self.assertEqual((grant["eligible"], grant["median"]), (1, 100.0))
        self.assertEqual(path.read_bytes(), before)
        self.assertEqual(sum(r["run_id"] == "previous" for r in self.grant_rows()), 1)

        rows = self.grant_rows()
        next(r for r in rows if r["run_id"] == "previous")["latency_ms"] = "1.0"
        self.write_grants(rows)
        self.assert_integrity_error("latency_ms differs from original attempt")

    def test_real_failure_before_grants_is_preserved(self):
        self.add_run(0)
        self.set_batches([], failure=True)
        path = self.campaign / "grant_batches.csv"
        for remove in (False, True):
            with self.subTest(remove=remove):
                if remove:
                    path.unlink()
                report = u.analyze(self.campaign, SETTINGS)
                audit = report["grant_batches_by_run"]
                self.assertEqual(len(audit), 1)
                self.assertEqual(audit[0]["raw_check"], "no_batches")
                self.assertIsNone(audit[0]["recorded_p95_ms"])
                self.assertIsNone(audit[0]["recomputed_p95_ms"])
                self.assertIsNone(audit[0]["p95_equals_max"])
                self.assertFalse(audit[0]["p95_equals_max_empirically_verified"])
                self.assertEqual(self.functional(report)["functional_failures"], 1)
                grant = next(r for r in report["configuration_intervals"]
                             if r["k_containers"] == 1 and r["metric"] == "grant_batch_p95_ms")
                self.assertEqual(grant["eligible"], 0)
                self.assertIsNone(grant["median"])

    def test_partial_batches_and_http_failure_are_preserved(self):
        self.add_run(0)
        self.set_batches([10.5, 30.25], failed_status=500, failure=True)
        report = u.analyze(self.campaign, SETTINGS)
        audit = report["grant_batches_by_run"][0]
        self.assertEqual(audit["observed_batches"], 2)
        self.assertEqual(audit["rank"], 2)
        self.assertEqual(audit["batch_sizes"], [100, 100])
        self.assertEqual(audit["recomputed_p95_ms"], 30.25)
        self.assertTrue(audit["p95_equals_max"])
        self.assertEqual(self.grant_rows()[-1]["http_status"], "500")
        self.assertEqual(self.functional(report)["functional_failures"], 1)
        grant = next(r for r in report["configuration_intervals"]
                     if r["k_containers"] == 1 and r["metric"] == "grant_batch_p95_ms")
        self.assertEqual(grant["eligible"], 0)

        (self.campaign / "grant_batches.csv").unlink()
        self.assert_integrity_error("missing for retained attempts")

    def test_only_failed_http_batch_remains_without_p95(self):
        self.add_run(0)
        self.set_batches([], failed_status=503, failure=True)
        report = u.analyze(self.campaign, SETTINGS)
        audit = report["grant_batches_by_run"][0]
        self.assertEqual(audit["observed_batches"], 0)
        self.assertEqual(audit["raw_check"], "missing_p95")
        self.assertIsNone(audit["recomputed_p95_ms"])
        self.assertIsNone(audit["p95_equals_max"])
        self.assertFalse(audit["p95_equals_max_empirically_verified"])
        self.assertEqual(self.functional(report)["functional_failures"], 1)

    def test_serialized_grant_precision_is_preserved(self):
        self.add_run(0)
        latencies = [1e-7, 0.1 + 0.2, 1, 12.345678901234567] + [
            20.0 + i for i in range(10)
        ] + [99.12345678901234]
        self.set_batches(latencies)
        rows = self.grant_rows()
        self.assertEqual([r["latency_ms"] for r in rows], [str(v) for v in latencies])
        self.assertEqual([float(r["latency_ms"]) for r in rows], latencies)
        report = u.analyze(self.campaign, SETTINGS)
        audit = report["grant_batches_by_run"][0]
        self.assertEqual(audit["recomputed_p95_ms"], latencies[-1])
        self.assertEqual(audit["recorded_p95_ms"], 99.1235)

        rows[1]["latency_ms"] = repr(math.nextafter(latencies[1], math.inf))
        self.write_grants(rows)
        self.assert_integrity_error("latency_ms differs from original attempt")

    def test_completed_campaign_with_all_three_k_values(self):
        for i in range(60):
            self.add_run(i)
        self.finish_campaign()
        report = u.analyze(self.campaign, SETTINGS)
        self.assertEqual(report["campaign_status"], "completed")
        self.assertTrue(report["collection_complete"])
        audit = report["grant_batches_by_run"]
        self.assertEqual(len(audit), 60)
        self.assertEqual({r["k_containers"] for r in audit}, {1, 3, 5})
        self.assertEqual(len(self.grant_rows()), 900)
        for entry in audit:
            self.assertEqual(entry["observed_batches"], 15)
            self.assertEqual(entry["batch_sizes"], [100] * 15)
            self.assertEqual(entry["rank"], 15)
            self.assertTrue(entry["p95_equals_max_expected"])
            self.assertTrue(entry["p95_equals_max"])
            self.assertTrue(entry["p95_equals_max_empirically_verified"])
            self.assertEqual(entry["raw_check"], "verified")
        for summary in report["configuration_intervals"]:
            self.assertEqual(summary["eligible"], 20)

    def test_equivalent_valid_inputs_preserve_statistical_results(self):
        for i in range(6):
            self.add_run(i)
            k = self.plan["schedule"][i]["k_containers"]
            self.set_batches([10.0 * k + i + j / 10 for j in range(15)], i)
        baseline = u.analyze(self.campaign, SETTINGS)
        self.write_grants(list(reversed(self.grant_rows())))
        reordered = u.analyze(self.campaign, SETTINGS)
        for name in (*u.TABLES, "constraint_compliance", "block_contrasts",
                     "grant_batches_by_run", "coldstart_uncertainty"):
            self.assertEqual(baseline[name], reordered[name], name)

        data = u.validation.analyze(self.campaign)
        deployments = [r for r in data["deployments"] if r["phase"] == u.PHASE]
        expected = [
            u.configuration(
                k, metric, [r for r in deployments if r["k_containers"] == k],
                self.plan["repeats"], SETTINGS,
            )
            for k in u.pv.K_VALUES for metric in u.METRICS
        ]
        self.assertEqual(baseline["configuration_intervals"], expected)
        pairs = [p for p in data["paired_comparisons"] if p["phase"] == u.PHASE]
        self.assertEqual(baseline["paired_effects"], u.paired_effects(pairs, SETTINGS))
        for k in (1, 3, 5):
            grant = next(r for r in baseline["configuration_intervals"]
                         if r["k_containers"] == k and r["metric"] == "grant_batch_p95_ms")
            first = (1, 3, 5).index(k)
            self.assertAlmostEqual(grant["median"], 10.0 * k + first + 1.5 + 1.4)

    def test_existing_directory_is_never_overwritten(self):
        self.output.mkdir()
        with mock.patch.object(u, "analyze") as analyze, mock.patch("sys.stderr"):
            self.assertEqual(u.main(self.args), 2)
            analyze.assert_not_called()


if __name__ == "__main__":
    unittest.main()
