"""Synthetic, offline checks for deployment-level uncertainty and margin sensitivity."""

from __future__ import annotations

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
        self.assertEqual(self.audit(None)["raw_check"], "unavailable")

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

    def test_consolidated_csv_tampering_is_rejected_by_p0_02(self):
        self.add_run(1)
        path = self.campaign / "container_concurrency_runs.csv"
        path.write_text(path.read_text().replace("test-1", "changed"))
        with self.assertRaisesRegex(ValueError, "consolidated CSV"):
            u.analyze(self.campaign, SETTINGS)

    def test_existing_directory_is_never_overwritten(self):
        self.output.mkdir()
        with mock.patch.object(u, "analyze") as analyze, mock.patch("sys.stderr"):
            self.assertEqual(u.main(self.args), 2)
            analyze.assert_not_called()


if __name__ == "__main__":
    unittest.main()
