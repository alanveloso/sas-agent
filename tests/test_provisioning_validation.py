"""Synthetic tests for independent provisioning validation; no Docker or services."""

from __future__ import annotations

import copy
import csv
import itertools
import platform
import sys
import tempfile
import unittest
from contextlib import ExitStack
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
for path in (ROOT, ROOT / "benchmarks/load"):
    if str(path) not in sys.path:
        sys.path.insert(0, str(path))

import container_concurrency_bench as ccb  # noqa: E402
import provisioning_validation as pv  # noqa: E402
from analysis import provisioning_validation as analysis  # noqa: E402


def row(**changes):
    value = {
        "run_id": "synthetic",
        "scenario": "A",
        "repeat": 1,
        "k_containers": 3,
        "device_seed": 205242,
        "total_devices": 1500,
        "create_ready_sec": 1.0,
        "load_wall_sec": 1.0,
        "grant_batch_latency_p95_ms": 100.0,
        "ram_peak_mb_sum": 200.0,
        "ram_after_load_mb_sum": 180.0,
        "stats_sweeps": 2,
        "devices_ok": 1500,
        "devices_failed": 0,
        "exit_code": 0,
        "persistence": "sqlite_file_full",
        "persistence_verified": True,
    }
    value.update(changes)
    return value


class ProvisioningValidationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.base_plan = pv.build_plan()

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.out = self.root / "campaign"
        self.calibration = self.root / "calibration.csv"
        synthetic = []
        for k in (1, 2, 3, 5, 10, 15):
            synthetic.append(row(
                run_id=f"cal-{k}", k_containers=k, device_seed=1000 + k,
                persistence="", persistence_verified="",
            ))
        pv.write_csv(self.calibration, synthetic, list(synthetic[0]))
        patcher = mock.patch.object(analysis, "CALIBRATION", self.calibration)
        patcher.start()
        self.addCleanup(patcher.stop)
        plan = copy.deepcopy(self.base_plan)
        plan["calibration"]["runs_sha256"] = pv.sha256_file(self.calibration)
        self.plan = pv.freeze(self.out, plan)
        self.counter = itertools.count(1)

    def item(self, repeat=1, k=3):
        return next(
            d for d in self.plan["schedule"]
            if d["repeat"] == repeat and d["k_containers"] == k
        )

    def add(self, repeat=1, k=3, failure=None, **changes):
        d = self.item(repeat, k)
        n = next(self.counter)
        run_id = f"synthetic-{n}"
        r = row(
            run_id=run_id,
            repeat=repeat,
            k_containers=k,
            k_order_in_block=d["k_order_in_block"],
            device_seed=d["device_seed"],
            population_sha256=d["population_sha256"],
            image_id="sha256:synthetic",
            commit="synthetic-commit",
            phase="independent_validation",
            campaign_id=pv.CAMPAIGN,
        )
        r.update(changes)
        status, classified = pv.classify(r, {})
        if failure:
            status, classified = "incomplete", failure
        r.update(status=status, failure_class=classified)
        record = {
            "deployment_id": d["deployment_id"],
            "block_id": d["block_id"],
            "k_containers": k,
            "run_id": run_id,
            "plan_sha256": self.plan["plan_sha256"],
            "status": status,
            "failure_class": classified,
            "system_failure": classified == "measured_system",
            "row": r,
            "capture": {},
        }
        pv.save_json(self.out / "attempts" / f"{n:04d}.json", record)
        return record

    def summary(self, result, k=3, phase="independent_validation"):
        return next(
            s for s in result["summary"]
            if s["phase"] == phase and s["k_containers"] == k
        )

    def test_01_twenty_blocks_with_three_treatments(self):
        schedule = self.plan["schedule"]
        blocks = {d["block_id"] for d in schedule}
        self.assertEqual(len(blocks), 20)
        for block in blocks:
            items = [d for d in schedule if d["block_id"] == block]
            self.assertEqual(sorted(d["k_containers"] for d in items), [1, 3, 5])
            self.assertEqual([d["k_order_in_block"] for d in items], [1, 2, 3])

    def test_02_sixty_deployments(self):
        self.assertEqual(self.plan["planned_deployments"], 60)
        self.assertEqual(len(self.plan["schedule"]), 60)
        self.assertEqual(len({d["deployment_id"] for d in self.plan["schedule"]}), 60)

    def test_03_reproducible_randomization(self):
        again = pv.build_plan()
        self.assertEqual(again["schedule"], self.base_plan["schedule"])
        orders = {
            tuple(d["k_containers"] for d in again["schedule"] if d["repeat"] == r)
            for r in range(1, 21)
        }
        self.assertGreater(len(orders), 1)
        with self.assertRaises(ValueError):
            pv.freeze(self.out, pv.build_plan(pv.DEFAULT_SEED + 1))

    def test_04_same_seed_and_population_within_block(self):
        for repeat in range(1, 21):
            items = [d for d in self.plan["schedule"] if d["repeat"] == repeat]
            self.assertEqual(len({d["device_seed"] for d in items}), 1)
            seed = items[0]["device_seed"]
            populations = [pv.population(seed, k) for k in (1, 3, 5)]
            self.assertEqual(populations[0], populations[1])
            self.assertEqual(populations[0], populations[2])
        historical = ccb._device_identity(42, 2, 1)
        self.assertEqual(historical[2], [("dock_k_w2", "sn_42_2_00000")])

    def test_05_distinct_seeds_between_blocks(self):
        seeds = {d["device_seed"] for d in self.plan["schedule"]}
        self.assertEqual(len(seeds), 20)
        self.assertNotEqual(pv.population(205242, 1), pv.population(206242, 1))

    def test_06_no_historical_seed_overlap(self):
        previous = pv.historical_seeds()
        seeds = {d["device_seed"] for d in self.plan["schedule"]}
        self.assertFalse((seeds | {self.plan["base_seed"]}) & previous)
        with self.assertRaises(ValueError):
            pv.build_plan(42)
        with self.assertRaises(ValueError):
            pv.build_plan(104242)

    def test_07_fixed_total_population(self):
        self.assertEqual(self.plan["population_mode"], "fixed_total")
        for d in self.plan["schedule"]:
            self.assertEqual(d["total_devices"], 1500)
            self.assertEqual(sum(d["devices_per_instance"]), 1500)

    def test_08_distribution(self):
        for k, expected in ((1, 1500), (3, 500), (5, 300)):
            self.assertEqual(self.item(1, k)["devices_per_instance"], [expected] * k)

    def test_09_separate_calibration_and_validation(self):
        self.add()
        result = analysis.analyze(self.out)
        self.assertEqual(
            [s["k_containers"] for s in result["summary"] if s["phase"] == "calibration"],
            [1, 2, 3, 5, 10, 15],
        )
        self.assertEqual(
            [s["k_containers"] for s in result["summary"]
             if s["phase"] == "independent_validation"],
            [1, 3, 5],
        )
        self.assertEqual(self.summary(result)["observed_deployments"], 1)
        self.assertEqual(
            self.summary(result, phase="calibration")["persistence_verified"],
            "unverified_historical",
        )
        self.add(2, 3, phase="calibration")
        with self.assertRaises(ValueError):
            analysis.analyze(self.out)

    def test_10_original_limits(self):
        self.assertEqual(self.plan["limits"], {
            "startup_sec": 60.0,
            "provisioning_sec": 1.5,
            "grant_batch_p95_ms": 1000.0,
            "memory_mb": 2048.0,
        })
        self.assertEqual(self.plan["persistence"]["mode"], "sqlite_file_full")
        instance = {
            "expected_database_path": "/data/test.db",
            "persistence": {
                "dialect": "sqlite",
                "database_list": [[0, "main", "/data/test.db"]],
                "file_exists": True,
                "journal_mode": "delete",
                "synchronous": 2,
            },
        }
        self.assertEqual(pv.persistence_status([instance], 1), ("sqlite_file_full", True))
        self.assertEqual(pv.persistence_status([{}], 1), (None, None))
        instance["persistence"]["journal_mode"] = "wal"
        self.assertEqual(pv.persistence_status([instance], 1), ("mismatch", False))
        declared = pv.evaluate_run(row(persistence_verified=None))
        self.assertEqual(declared["constraints"]["persistence"], "inconclusive")

    def test_11_observed_maxima(self):
        result = analysis.summarize("independent_validation", 3, [
            row(load_wall_sec=0.5, ram_peak_mb_sum=100, ram_after_load_mb_sum=300),
            row(load_wall_sec=1.4, ram_peak_mb_sum=250, ram_after_load_mb_sum=200),
        ], 2)
        self.assertEqual(result["worst_provisioning_sec"], 1.4)
        self.assertEqual(result["worst_memory_mb"], 300)
        self.assertAlmostEqual(result["margin_provisioning_sec"], 0.1)

    def test_12_simultaneous_constraints(self):
        boundary = row(
            create_ready_sec=60.0, load_wall_sec=1.5,
            grant_batch_latency_p95_ms=1000.0, ram_peak_mb_sum=2048.0,
        )
        self.assertEqual(pv.evaluate_run(boundary)["overall"], "pass")
        result = analysis.summarize("independent_validation", 3, [boundary], 1)
        self.assertEqual(result["all_constraints"], "pass")
        self.assertEqual(result["frequency_satisfying_all_observed"], 1.0)

    def test_13_missing_memory(self):
        missing = row(
            ram_peak_mb_sum="", ram_after_load_mb_sum=0,
            rss_mb=100, process_pss_mb=100,
        )
        result = pv.evaluate_run(missing)
        self.assertIsNone(result["values"]["memory_mb"])
        self.assertEqual(result["constraints"]["memory_mb"], "inconclusive")
        summary = analysis.summarize("independent_validation", 3, [missing], 1)
        self.assertEqual(summary["inconclusive_runs"], 1)
        self.assertIsNone(summary["worst_memory_mb"])

    def test_14_single_constraint_violation(self):
        for column, constraint, value in (
            ("create_ready_sec", "startup_sec", 61),
            ("load_wall_sec", "provisioning_sec", 1.6),
            ("grant_batch_latency_p95_ms", "grant_batch_p95_ms", 1001),
            ("ram_after_load_mb_sum", "memory_mb", 2049),
        ):
            with self.subTest(constraint=constraint):
                result = pv.evaluate_run(row(**{column: value}))
                self.assertEqual(
                    [k for k, v in result["constraints"].items() if v == "fail"],
                    [constraint],
                )
                self.assertEqual(result["overall"], "fail")
                self.assertTrue(result["complete"])

    def test_15_functional_failure(self):
        failed = self.add(
            devices_ok=1499, devices_failed=1, exit_code=1,
            failure_class="measured_system",
        )
        self.assertEqual(failed["failure_class"], "measured_system")
        self.assertFalse(pv.retryable(failed))
        summary = self.summary(analysis.analyze(self.out))
        self.assertEqual(summary["functional_failures"], 1)
        self.assertEqual(summary["complete_deployments"], 0)
        self.assertEqual(summary["all_constraints"], "fail")

    def test_16_incomplete_block(self):
        self.add(1, 3, load_wall_sec=1.0)
        self.add(1, 5, load_wall_sec=0.8)
        result = analysis.analyze(self.out)
        block = next(
            b for b in result["blocks"]
            if b["phase"] == "independent_validation" and b["block_id"] == "b01"
        )
        self.assertFalse(block["complete"])
        self.assertEqual(block["missing_k"], [1])
        pairs = [
            p for p in result["paired_comparisons"]
            if p["phase"] == "independent_validation" and p["block_id"] == "b01"
            and p["metric"] == "provisioning_sec"
        ]
        by_k = {p["comparison_k"]: p for p in pairs}
        self.assertFalse(by_k[1]["eligible"])
        self.assertIsNone(by_k[1]["comparison_minus_reference"])
        self.assertTrue(by_k[5]["eligible"])
        self.assertEqual(by_k[5]["reference_k"], 3)
        self.assertAlmostEqual(by_k[5]["comparison_minus_reference"], -0.2)
        self.assertEqual(self.summary(result)["all_constraints"], "inconclusive")

    def test_17_duplicate_detection(self):
        self.add()
        self.add()
        with self.assertRaisesRegex(ValueError, "duplicate"):
            analysis.analyze(self.out)

    def test_18_unfavorable_results_preserved(self):
        first = self.add(1, 1, load_wall_sec=3.8)
        self.assertEqual(first["status"], "completed_with_violations")
        self.assertFalse(pv.retryable(first))
        result = analysis.analyze(self.out)
        summary = self.summary(result, 1)
        self.assertEqual(summary["complete_deployments"], 1)
        self.assertEqual(summary["runs_with_violations"], 1)
        self.assertEqual(summary["worst_provisioning_sec"], 3.8)
        pv.persist(self.out, self.plan)
        with (self.out / "container_concurrency_runs.csv").open(newline="") as fh:
            rows = list(csv.DictReader(fh))
        self.assertEqual([r["run_id"] for r in rows], [first["run_id"]])

    def test_19_resume_continues_without_replacing_results(self):
        unfavorable = self.add(1, 1, load_wall_sec=3.8)
        failed = self.add(
            1, 3, devices_ok=0, devices_failed=1500, exit_code=1,
            failure_class="measured_system",
        )
        interrupted = self.add(1, 5, failure="interrupted", exit_code=130)
        certs = self.root / "certs"
        certs.mkdir()
        (certs / "ca.cert").write_text("synthetic")
        pv.save_json(self.out / "container_concurrency_manifest.json", {
            "image": {"id": "sha256:synthetic"},
            "git": {"commit": "synthetic-commit"},
            "plan_sha256": self.plan["plan_sha256"],
            "certs_fingerprint": pv.sha256_file(certs / "ca.cert"),
            "node": platform.node(),
            "platform": platform.platform(),
            "invocations": [],
        })
        calls = []

        def fake_run(**kwargs):
            calls.append((kwargs["repeat"], kwargs["k"]))
            capture = kwargs["capture"]
            capture["instances"] = [
                {
                    "image_id": "sha256:synthetic",
                    "expected_database_path": f"/data/{i}.db",
                    "persistence": {
                        "dialect": "sqlite",
                        "database_list": [[0, "main", f"/data/{i}.db"]],
                        "file_exists": True,
                        "journal_mode": "delete",
                        "synchronous": 2,
                    },
                }
                for i in range(kwargs["k"])
            ]
            return row(
                run_id=capture["run_id"], repeat=kwargs["repeat"],
                k_containers=kwargs["k"], k_order_in_block=kwargs["order_idx"],
                device_seed=kwargs["seed"],
            )

        args = pv.parse_args(["--out-dir", str(self.out), "--resume"])
        with ExitStack() as stack:
            for target, name, value in (
                (pv, "inspect_image", "sha256:synthetic"),
                (ccb, "_resolve_certs", certs),
                (pv, "git_snapshot", {"commit": "synthetic-commit"}),
                (pv, "build_mtls_context", object()),
                (pv, "cleanup_leftovers", None),
                (pv, "wait_thermal_gate", {"passed": True}),
            ):
                stack.enter_context(mock.patch.object(target, name, return_value=value))
            stack.enter_context(mock.patch.object(ccb, "_run_scenario", side_effect=fake_run))
            stack.enter_context(mock.patch.object(pv.time, "sleep"))
            stack.enter_context(mock.patch("builtins.print"))
            self.assertEqual(pv.execute(args, self.out, self.plan), 0)

        expected = [
            (d["repeat"], d["k_containers"]) for d in self.plan["schedule"]
            if (d["repeat"], d["k_containers"]) not in ((1, 1), (1, 3))
        ]
        self.assertEqual(calls, expected)
        attempts = pv.load_attempts(self.out)
        self.assertEqual(len(attempts), 61)
        retained = pv.retained_runs(self.plan, attempts)
        self.assertEqual(retained["b01_k1"]["run_id"], unfavorable["run_id"])
        self.assertEqual(retained["b01_k3"]["run_id"], failed["run_id"])
        self.assertIn(interrupted["run_id"], [a["run_id"] for a in attempts])
        self.assertNotEqual(retained["b01_k5"]["run_id"], interrupted["run_id"])
        manifest = pv.read_json(self.out / "container_concurrency_manifest.json")
        self.assertEqual(manifest["status"], "completed")

    def test_20_no_recalibration(self):
        for repeat in range(1, 21):
            self.add(repeat, 1)
            self.add(repeat, 3, load_wall_sec=2.0)
            self.add(repeat, 5)
        before = self.calibration.read_bytes()
        with mock.patch("analysis.provisioning_selection.select") as select:
            result = analysis.analyze(self.out)
            select.assert_not_called()
        self.assertEqual(result["selected_k_original"], 3)
        self.assertFalse(result["recalibration_performed"])
        self.assertEqual(result["limits"], pv.LIMITS)
        self.assertEqual(self.summary(result, 3)["runs_with_violations"], 20)
        self.assertEqual(self.calibration.read_bytes(), before)


if __name__ == "__main__":
    unittest.main()
