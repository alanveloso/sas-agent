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

from benchmarks.load import container_concurrency_bench as ccb  # noqa: E402
from benchmarks.load import provisioning_validation as pv  # noqa: E402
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
        "persistence_evidence": "inspected_equivalent_connection",
        "load_complete": True,
    }
    value.update(changes)
    ok = value["devices_ok"]
    failed = value["devices_failed"]
    defaults = {
        "registration_attempted": 1500,
        "registration_success": 1500 - failed,
        "registration_failed": failed,
        "grant_attempted": 1500,
        "grant_success": ok,
        "grant_failed": failed,
        "devices_unaccounted": 1500 - ok - failed,
    }
    for key, default in defaults.items():
        value.setdefault(key, default)
    k = value["k_containers"]
    value.setdefault("image_id", "sha256:synthetic")
    value.setdefault("expected_image_id", "sha256:synthetic")
    value.setdefault("observed_image_ids", ["sha256:synthetic"] * k)
    value.setdefault("image_verification_status", "confirmed")
    return value


def instance(run_id, i=0, image="sha256:synthetic"):
    return {
        "container": f"sas-ccon-{run_id}-w{i}",
        "container_id": f"{run_id}-container-{i}",
        "owner_run_id": run_id,
        "image_id": image,
        "expected_database_path": f"/data/sas_{run_id}_{i}.db",
        "persistence": {
            "dialect": "sqlite",
            "database_list": [[0, "main", f"/data/sas_{run_id}_{i}.db"]],
            "database_path": f"/data/sas_{run_id}_{i}.db",
            "file_exists": True,
            "same_file": True,
            "journal_mode": "delete",
            "synchronous": 2,
            "connection_origin": pv.EQUIVALENT_CONNECTION,
            "configuration_source": "SAS_DATABASE_PATH",
            "database_url_override": False,
            "registrations": 1500,
            "grants": 1500,
            "unexpected_registrations": 0,
            "unexpected_grants": 0,
        },
    }


def capture_for(run_id, k, images=None):
    images = ["sha256:synthetic"] * k if images is None else images
    instances = [instance(run_id, i, images[i]) for i in range(k)]
    return {
        "run_id": run_id,
        "containers": [i["container"] for i in instances],
        "created_container_ids": [i["container_id"] for i in instances],
        "instances": instances,
    }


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
        images = changes.pop("images", None)
        recovery = changes.pop("recovery", None)
        r.update(changes)
        capture = capture_for(run_id, k, images)
        verification = pv.image_verification(capture, k, "sha256:synthetic", run_id)
        r.update(verification)
        observed = verification["observed_image_ids"]
        r["image_id"] = (
            observed[0] if observed[0] and all(x == observed[0] for x in observed) else None
        )
        status, classified = pv.classify(r, {})
        if failure:
            status, classified = "incomplete", failure
        if verification["image_verification_status"] == "mismatch":
            status, classified = "incomplete", "image_mismatch"
        r.update(status=status, failure_class=classified)
        record = {
            "deployment_id": d["deployment_id"],
            "block_id": d["block_id"],
            "k_containers": k,
            "run_id": run_id,
            "plan_sha256": self.plan["plan_sha256"],
            "commit": "synthetic-commit",
            "status": status,
            "failure_class": classified,
            "system_failure": (
                classified == "measured_system" or (r.get("devices_failed") or 0) > 0
            ),
            "row": r,
            "capture": capture,
            **verification,
        }
        if recovery:
            record["recovery"] = recovery
        pv.save_json(self.out / "attempts" / f"{n:04d}.json", record)
        self.sync()
        return record

    def sync(self):
        path = self.out / "container_concurrency_manifest.json"
        if not path.exists():
            pv.save_json(path, {
                "image": {"id": "sha256:synthetic"},
                "git": {"commit": "synthetic-commit"},
                "plan_sha256": self.plan["plan_sha256"],
                "invocations": [],
            })
        try:
            pv.persist(self.out, self.plan)
        except ValueError:
            # Duplicate fixtures are intentionally invalid; analysis must reject them.
            pass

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
        inspected = instance("synthetic")
        self.assertEqual(pv.persistence_status([inspected], 1), ("sqlite_file_full", True))
        self.assertEqual(pv.persistence_status([{}], 1), (None, None))
        inspected["persistence"]["journal_mode"] = "wal"
        self.assertEqual(pv.persistence_status([inspected], 1), ("mismatch", False))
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
            capture.update(capture_for(capture["run_id"], kwargs["k"]))
            capture["accounting"] = {
                key: row()[key]
                for key in (*ccb.OPERATION_FIELDS, "devices_ok", "devices_failed",
                            "devices_unaccounted")
            }
            capture["load_complete"] = True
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


    def run_worker(self, count=3, transform=None, fail_grant_batch=None):
        progress = ccb._new_worker_progress(2, count)
        requests = []
        grant_index = 0

        def post(url, json):
            nonlocal grant_index
            requests.append((url, json))
            response = mock.Mock()
            response.status_code = 200
            response.raise_for_status.return_value = None
            if url.endswith("/registration"):
                items = [
                    {
                        "cbsdId": f"{r['fccId']}/{r['cbsdSerialNumber']}",
                        "response": {"responseCode": 0},
                    }
                    for r in json["registrationRequest"]
                ]
                payload = {"registrationResponse": items}
                if transform:
                    transform("registration", payload)
                response.json.return_value = payload
            elif url.endswith("/grant"):
                current = grant_index
                grant_index += 1
                if fail_grant_batch is not None and current == fail_grant_batch:
                    raise RuntimeError("worker interrupted")
                items = [
                    {
                        "cbsdId": r["cbsdId"],
                        "grantId": f"grant-{current}-{i}",
                        "response": {"responseCode": 0},
                    }
                    for i, r in enumerate(json["grantRequest"])
                ]
                payload = {"grantResponse": items}
                if transform:
                    transform("grant", payload)
                response.json.return_value = payload
            return response

        client = mock.MagicMock()
        client.__enter__.return_value = client
        client.post.side_effect = post
        error = None
        with mock.patch.object(ccb.httpx, "Client", return_value=client):
            try:
                ccb._load_one_container(
                    port=1, ctx=None, worker_id=2, device_count=count,
                    slice_low=ccb.BAND_LOW_HZ, slice_high=ccb.BAND_HIGH_HZ,
                    seed=205242, global_offset=0, progress=progress,
                )
            except RuntimeError as exc:
                error = exc
        counts = ccb._worker_counts(progress)
        self.assertEqual(sum(counts.values()), count)
        self.assertTrue(all(v >= 0 for v in counts.values()))
        return progress, requests, error

    def test_21_registration_and_grant_fail_for_same_device(self):
        def transform(operation, payload):
            payload[f"{operation}Response"][0] = {"response": {"responseCode": 103}}

        p, requests, error = self.run_worker(transform=transform)
        self.assertIsNone(error)
        self.assertEqual(p["registration_failed"], 1)
        self.assertEqual(p["grant_failed"], 1)
        self.assertEqual(ccb._worker_counts(p), {
            "devices_ok": 2, "devices_failed": 1, "devices_unaccounted": 0,
        })
        grant = next(body for url, body in requests if url.endswith("/grant"))
        self.assertEqual(len(grant["grantRequest"]), 3)

    def test_22_only_grant_fails(self):
        def transform(operation, payload):
            if operation == "grant":
                payload["grantResponse"][1] = {"response": {"responseCode": 300}}

        p, _, _ = self.run_worker(transform=transform)
        self.assertEqual(p["registration_success"], 3)
        self.assertEqual(p["registration_failed"], 0)
        self.assertEqual(p["grant_failed"], 1)
        self.assertEqual(ccb._worker_counts(p)["devices_failed"], 1)

    def test_23_registration_cardinality(self):
        def transform(operation, payload):
            if operation == "registration":
                payload["registrationResponse"].append(
                    {"cbsdId": "unexpected", "response": {"responseCode": 0}}
                )

        p, _, _ = self.run_worker(transform=transform)
        self.assertEqual(p["registration_attempted"], 3)
        self.assertTrue(p["system_failure"])
        self.assertTrue(any("additional" in i["message"] for i in p["issues"]))

    def test_24_incomplete_grant_response(self):
        def transform(operation, payload):
            if operation == "grant":
                payload["grantResponse"] = payload["grantResponse"][:1]

        p, _, _ = self.run_worker(transform=transform)
        self.assertEqual(p["grant_attempted"], 3)
        self.assertEqual(p["grant_success"], 1)
        self.assertEqual(ccb._worker_counts(p), {
            "devices_ok": 1, "devices_failed": 0, "devices_unaccounted": 2,
        })

    def test_25_unknown_device_result(self):
        def transform(operation, payload):
            if operation == "grant":
                payload["grantResponse"][0] = {}
                payload["grantResponse"][1]["cbsdId"] = "another-device"

        p, _, _ = self.run_worker(transform=transform)
        self.assertEqual(ccb._worker_counts(p), {
            "devices_ok": 1, "devices_failed": 0, "devices_unaccounted": 2,
        })
        self.assertEqual(p["grant_failed"], 0)

    def test_26_device_accounting_consistency(self):
        p, _, _ = self.run_worker(count=205)
        self.assertEqual(p["registration_attempted"], 205)
        self.assertEqual(p["grant_success"], 205)
        r = row()
        pv.check_accounting(r)
        r["devices_unaccounted"] = 1
        with self.assertRaises(ValueError):
            pv.check_accounting(r)

    def test_27_negative_counters_rejected(self):
        for field in (*ccb.OPERATION_FIELDS, "devices_ok", "devices_failed",
                      "devices_unaccounted"):
            with self.subTest(field=field):
                r = row()
                r[field] = -1
                with self.assertRaises(ValueError):
                    pv.check_accounting(r)

    def test_28_worker_interruption_preserves_completed_batches(self):
        def transform(operation, payload):
            if operation == "registration":
                payload["registrationResponse"][0] = {"response": {"responseCode": 103}}

        p, _, error = self.run_worker(
            count=205, transform=transform, fail_grant_batch=1,
        )
        self.assertIsNotNone(error)
        self.assertEqual(len(p["grant_batches"]), 1)
        self.assertEqual(p["grant_batches"][0]["worker_id"], 2)
        self.assertEqual(p["stage"], "grant")
        self.assertEqual(p["batch_index"], 1)
        self.assertEqual(p["grant_success"], 100)
        self.assertEqual(p["registration_failed"], 3)
        self.assertTrue(p["system_failure"])
        capture = {"workers": [p], "failure_class": "harness"}
        r = row(
            total_devices=205,
            **{name: p[name] for name in ccb.OPERATION_FIELDS},
            **ccb._worker_counts(p),
            exit_code=2, load_complete=False,
        )
        self.assertEqual(pv.classify(r, capture), ("system_failed", "measured_system"))
        self.assertFalse(pv.retryable({
            "failure_class": "harness", "capture": capture, "row": r,
        }))

    def execute_fake(self, *, images=None, resume=False, recovery=None, system_failure=False):
        certs = self.root / "certs"
        certs.mkdir(exist_ok=True)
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
            k = kwargs["k"]
            selected = images(kwargs) if images else None
            capture.update(capture_for(capture["run_id"], k, selected))
            r = row(
                run_id=capture["run_id"], repeat=kwargs["repeat"],
                k_containers=k, k_order_in_block=kwargs["order_idx"],
                device_seed=kwargs["seed"],
            )
            if system_failure:
                r.update(row(
                    run_id=capture["run_id"], repeat=kwargs["repeat"],
                    k_containers=k, k_order_in_block=kwargs["order_idx"],
                    device_seed=kwargs["seed"], devices_ok=1499,
                    devices_failed=1, exit_code=1,
                ))
                capture["failure_class"] = "measured_system"
            capture["accounting"] = {
                key: r[key]
                for key in (*ccb.OPERATION_FIELDS, "devices_ok", "devices_failed",
                            "devices_unaccounted")
            }
            capture["load_complete"] = True
            return r

        argv = ["--out-dir", str(self.out)]
        if resume:
            argv.append("--resume")
        if recovery:
            argv.extend(["--recover-image-mismatch", recovery])
        args = pv.parse_args(argv)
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
            code = pv.execute(args, self.out, self.plan)
        return code, calls

    def test_29_divergent_docker_image_stops_campaign(self):
        code, calls = self.execute_fake(
            images=lambda kw: ["sha256:other"] * kw["k"],
        )
        self.assertEqual(code, 2)
        self.assertEqual(len(calls), 1)
        attempt = pv.load_attempts(self.out)[0]
        self.assertEqual(attempt["image_verification_status"], "mismatch")
        self.assertEqual(attempt["row"]["expected_image_id"], "sha256:synthetic")
        self.assertEqual(attempt["row"]["image_id"], "sha256:other")
        self.assertFalse(pv.retryable(attempt))

    def test_30_unverifiable_docker_image(self):
        self.add(1, 3, images=[None, "sha256:synthetic", "sha256:synthetic"])
        self.add(1, 5)
        result = analysis.analyze(self.out)
        summary = self.summary(result, 3)
        self.assertEqual(summary["image_unavailable_deployments"], 1)
        self.assertEqual(summary["excluded_image_mismatch"], 0)
        self.assertEqual(summary["all_constraints"], "inconclusive")
        self.assertIsNone(summary["worst_provisioning_sec"])

    def test_31_explicit_recovery_after_image_mismatch(self):
        self.execute_fake(images=lambda kw: ["sha256:other"] * kw["k"])
        path = next((self.out / "attempts").glob("*.json"))
        original = path.read_bytes()
        with self.assertRaisesRegex(ValueError, "explicit recovery"):
            self.execute_fake(resume=True)
        code, calls = self.execute_fake(
            resume=True, recovery="corrected container image infrastructure",
        )
        self.assertEqual(code, 0)
        self.assertEqual(len(calls), 60)
        self.assertEqual(path.read_bytes(), original)
        attempts = pv.load_attempts(self.out)
        self.assertEqual(len(attempts), 61)
        self.assertEqual(
            attempts[1]["recovery"]["previous_run_id"], attempts[0]["run_id"],
        )
        pv.verify_evidence(self.out, self.plan, require_complete=True)

    def test_32_incompatible_image_excluded_from_pairs(self):
        self.add(1, 3)
        self.add(1, 5, images=["sha256:other"] * 5)
        result = analysis.analyze(self.out)
        pair = next(
            p for p in result["paired_comparisons"]
            if p["phase"] == "independent_validation" and p["block_id"] == "b01"
            and p["comparison_k"] == 5 and p["metric"] == "provisioning_sec"
        )
        self.assertFalse(pair["eligible"])
        self.assertIsNone(pair["comparison_minus_reference"])
        summary = self.summary(result, 5)
        self.assertEqual(summary["excluded_image_mismatch"], 1)
        self.assertIsNone(summary["worst_provisioning_sec"])

    def test_33_sixty_attempts_with_one_incompatible_image(self):
        for d in self.plan["schedule"]:
            changes = {}
            if d["repeat"] == 1 and d["k_containers"] == 3:
                changes["images"] = ["sha256:other"] * 3
            self.add(d["repeat"], d["k_containers"], **changes)
        self.assertEqual(len(pv.load_attempts(self.out)), 60)
        with self.assertRaisesRegex(ValueError, "image mismatch"):
            pv.verify_evidence(self.out, self.plan, require_complete=True)
        self.assertFalse(analysis.analyze(self.out)["collection_complete"])

    def test_34_legitimate_system_failure_preserved(self):
        failed = self.add(
            1, 3, devices_ok=1499, devices_failed=1, exit_code=1,
            images=[None, None, None],
        )
        self.assertFalse(pv.retryable(failed))
        result = analysis.analyze(self.out)
        self.assertEqual(self.summary(result, 3)["functional_failures"], 1)
        with self.assertRaisesRegex(ValueError, "no unresolved image mismatch"):
            self.execute_fake(resume=True, recovery="not applicable")
        duplicate = copy.deepcopy(failed)
        duplicate["run_id"] = "replacement"
        duplicate["row"]["run_id"] = "replacement"
        duplicate["recovery"] = {
            "previous_run_id": failed["run_id"], "reason": "invalid replacement",
        }
        with self.assertRaisesRegex(ValueError, "duplicate"):
            pv.retained_runs(self.plan, [failed, duplicate])

    def test_35_historical_persistence_is_declared(self):
        self.add()
        result = analysis.analyze(self.out)
        summary = self.summary(result, phase="calibration")
        self.assertEqual(summary["persistence_evidence"], {"declared": 1})
        self.assertEqual(summary["constraint_persistence"], "inconclusive")

    def test_36_persistence_equivalent_connection(self):
        inspected = instance("synthetic")
        self.assertEqual(
            pv.persistence_evidence([inspected], 1), "inspected_equivalent_connection",
        )
        planned = [d for d in self.plan["schedule"] if d["k_containers"] == 3]
        self.assertEqual(len(planned), 20)
        records = []

        def add_planned(deployment):
            record = self.add(deployment["repeat"], 3)
            instances = record["capture"]["instances"]
            self.assertEqual(len(instances), 3)
            self.assertEqual(
                pv.persistence_evidence(instances, 3), "inspected_equivalent_connection")
            self.assertEqual(
                record["row"]["persistence_evidence"], "inspected_equivalent_connection")
            self.assertEqual(
                pv.evaluate_run(record["row"])["constraints"]["persistence"], "pass")
            records.append(record)

        add_planned(planned[0])
        partial = analysis.analyze(self.out)
        summary = self.summary(partial)
        self.assertEqual(summary["planned_deployments"], 20)
        self.assertEqual(summary["observed_deployments"], 1)
        self.assertEqual(summary["constraint_persistence"], "inconclusive")
        self.assertEqual(
            summary["persistence_evidence"], {"inspected_equivalent_connection": 1})
        self.assertEqual(summary["persistence_durability"], "not_demonstrated")

        for deployment in planned[1:]:
            add_planned(deployment)
        self.assertEqual(
            [r["row"]["repeat"] for r in records], [d["repeat"] for d in planned])
        self.assertEqual(len({r["row"]["repeat"] for r in records}), 20)
        self.assertEqual(len({r["deployment_id"] for r in records}), 20)
        for record, deployment in zip(records, planned):
            self.assertEqual(record["deployment_id"], deployment["deployment_id"])
            self.assertEqual(record["row"]["device_seed"], deployment["device_seed"])
            self.assertEqual(
                record["row"]["population_sha256"], deployment["population_sha256"])

        result = analysis.analyze(self.out)
        summary = self.summary(result)
        self.assertEqual(summary["planned_deployments"], 20)
        self.assertEqual(summary["observed_deployments"], 20)
        self.assertEqual(summary["constraint_persistence"], "pass")
        self.assertEqual(
            summary["persistence_evidence"], {"inspected_equivalent_connection": 20},
        )
        self.assertEqual(summary["persistence_durability"], "not_demonstrated")
        details = [d for d in result["deployments"]
                   if d["phase"] == "independent_validation"]
        self.assertEqual(len(details), 20)
        for detail in details:
            self.assertEqual(detail["constraint_persistence"], "pass")
            self.assertEqual(
                detail["persistence_evidence"], "inspected_equivalent_connection")
        self.assertFalse(result["collection_complete"])
        self.assertEqual(self.plan["planned_deployments"], 60)
        for k in (1, 5):
            self.assertEqual(
                self.summary(result, k)["constraint_persistence"], "inconclusive")

    def test_37_incompatible_persistence_pragma(self):
        inspected = instance("synthetic")
        inspected["persistence"]["synchronous"] = 1
        self.assertEqual(pv.persistence_evidence([inspected], 1), "mismatch")
        r = row(persistence="mismatch", persistence_verified=False,
                persistence_evidence="mismatch")
        self.assertEqual(pv.evaluate_run(r)["constraints"]["persistence"], "fail")

    def test_38_incorrect_sqlite_file(self):
        inspected = instance("synthetic")
        inspected["persistence"]["database_path"] = "/data/other.db"
        inspected["persistence"]["database_url_override"] = True
        self.assertEqual(pv.persistence_evidence([inspected], 1), "mismatch")
        inspected = instance("synthetic")
        inspected["persistence"]["unexpected_registrations"] = 1
        self.assertEqual(pv.persistence_evidence([inspected], 1), "mismatch")

    def test_39_missing_persistence_evidence(self):
        self.assertEqual(pv.persistence_evidence([{}], 1), "unavailable")
        r = row(persistence_verified=None, persistence_evidence="declared")
        self.assertEqual(pv.evaluate_run(r)["constraints"]["persistence"], "inconclusive")

    def test_40_validation_does_not_remove_existing_containers(self):
        specs = []

        def start(spec):
            specs.append(spec)
            raise RuntimeError("synthetic start failure")

        with mock.patch.multiple(
            ccb,
            docker_run=mock.Mock(side_effect=start),
            docker_rm=mock.Mock(),
            _capture_instance=mock.Mock(return_value={}),
            _remove_owned_container=mock.Mock(),
            host_load_snapshot=mock.Mock(return_value={}),
        ):
            for capture in ({"run_id": "synthetic"}, None):
                ccb._run_scenario(
                    scenario="A", k=1, total_devices=1500, seed=205242,
                    image="sha256:synthetic", base_port=19200, certs=Path("."),
                    ctx=None, ready_timeout=1, repeat=1, order_idx=1,
                    capture=capture,
                )
        self.assertEqual([s.remove_existing for s in specs], [False, True])


if __name__ == "__main__":
    unittest.main()
