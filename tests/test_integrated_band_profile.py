"""Unit tests for the integrated BandProfile experimental harness.

All HTTP and Docker interactions in this module are mocked. The experimental
benchmark itself uses real SAS Agent containers.
"""

from __future__ import annotations

import copy
import json
import subprocess
import sys
import tempfile
import time
import unittest
from contextlib import ExitStack
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import Mock, patch

ROOT = Path(__file__).resolve().parents[1]
LOAD_DIR = ROOT / "benchmarks" / "load"
for _path in (ROOT, LOAD_DIR):
    if str(_path) not in sys.path:
        sys.path.insert(0, str(_path))

import httpx  # noqa: E402

from benchmarks.load import common  # noqa: E402
from benchmarks.load import integrated_band_profile_bench as bench  # noqa: E402
from benchmarks.load import integrated_band_profile_evidence as evidence  # noqa: E402
from benchmarks.load import integrated_band_profile_plan as plan  # noqa: E402
from analysis import validate_integrated_band_profile as validator  # noqa: E402


def response(operation: str, items: list[dict], codes: list[int] | None = None,
             status: int = 200) -> httpx.Response:
    codes = [0] * len(items) if codes is None else codes
    return httpx.Response(
        status,
        json={
            f"{operation}Response": [
                {"response": {"responseCode": code}} for code in codes
            ]
        },
    )


class PlanningTests(unittest.TestCase):
    def setUp(self) -> None:
        self.config = plan.default_config()
        self.profiles = plan.validate_config(self.config)

    def test_default_profiles_and_populations(self) -> None:
        self.assertEqual(self.config["populations"], {"A": 1000, "B": 300, "C": 133})
        self.assertEqual(self.config["repeats"], 5)
        expected = {
            "A": (3550, 3700, False),
            "B": (3700, 3800, False),
            "C": (3800, 3820, True),
            "C_replacement": (3840, 3860, True),
        }
        for key, (low, high, synthetic) in expected.items():
            profile = self.profiles[key]
            self.assertEqual(profile.normalized["band_low_hz"], low * 1_000_000)
            self.assertEqual(profile.normalized["band_high_hz"], high * 1_000_000)
            self.assertEqual(profile.synthetic, synthetic)
            self.assertEqual(profile.delivery, "BAND_PROFILE_FILE")
            self.assertEqual(len(profile.config_sha256), 64)

    def test_builtin_delivery(self) -> None:
        profile = plan.load_profile("A", "cbrs_winnforum", "builtin")
        self.assertEqual(profile.delivery, "BAND_PROFILE")
        synthetic = plan.load_profile(
            "C", self.config["profiles"]["C"], "builtin"
        )
        self.assertEqual(synthetic.delivery, "BAND_PROFILE_FILE")

    def test_invalid_configuration_is_rejected(self) -> None:
        cases = [
            ("repeats", 0),
            ("seed", -1),
            ("batch_size", 101),
            ("request_timeout_sec", 0),
            ("sample_interval_sec", float("nan")),
            ("conditions", ["joint"]),
            ("conditions", ["selective", "selective"]),
            ("base_port", 65535),
            ("populations", {"A": 0, "B": 1, "C": 1}),
            ("populations", {"A": 1, "B": 1}),
        ]
        for key, value in cases:
            with self.subTest(key=key, value=value):
                config = copy.deepcopy(self.config)
                config[key] = value
                with self.assertRaises(ValueError):
                    plan.validate_config(config)
        config = copy.deepcopy(self.config)
        config["unknown"] = 1
        with self.assertRaises(ValueError):
            plan.validate_config(config)

    def test_overlapping_profiles_are_rejected(self) -> None:
        self.config["profiles"]["C"] = self.config["profiles"]["A"]
        with self.assertRaisesRegex(ValueError, "overlapping"):
            plan.validate_config(self.config)

    def test_invalid_profile_file_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "profile.json"
            data = copy.deepcopy(self.profiles["C"].data)
            data["band_high_hz"] = data["band_low_hz"]
            path.write_text(json.dumps(data), encoding="utf-8")
            with self.assertRaises(ValueError):
                plan.load_profile("C", str(path))
            data = copy.deepcopy(self.profiles["C"].data)
            data["unexpected"] = True
            path.write_text(json.dumps(data), encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "unknown"):
                plan.load_profile("C", str(path))

    def test_cli_overrides_configuration(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "config.json"
            path.write_text(json.dumps({
                "seed": 7, "populations": {"A": 12},
            }), encoding="utf-8")
            args = bench.parse_args([
                "--config", str(path), "--repeats", "8",
                "--population-b", "4", "--probe-interval-sec", "0.5",
            ])
            config = bench.config_from_args(args)
        self.assertEqual(config["seed"], 7)
        self.assertEqual(config["repeats"], 8)
        self.assertEqual(config["populations"], {"A": 12, "B": 4, "C": 133})
        self.assertEqual(config["probe_interval_sec"], 0.5)

    def test_frequency_vectors_have_predefined_profile_specific_results(self) -> None:
        vectors = {v["vector_id"]: v for v in plan.build_vectors(self.profiles)}
        for owner in plan.PROFILE_KEYS:
            vector = vectors[f"frequency_{owner}"]
            for target in plan.PROFILE_KEYS:
                expected = 0 if owner == target else 300
                self.assertEqual(vector["expected"][target]["code"], expected)
        for target in plan.PROFILE_KEYS:
            self.assertEqual(vectors["outside_all"]["expected"][target]["code"], 300)

    def test_power_raster_and_registration_controls(self) -> None:
        vectors = {v["vector_id"]: v for v in plan.build_vectors(self.profiles)}
        self.assertEqual(vectors["power_A_at_limit"]["max_eirp"], 20.0)
        self.assertEqual(vectors["power_B_at_limit"]["max_eirp"], 27.0)
        self.assertEqual(vectors["power_A_at_limit"]["expected"]["A"]["code"], 0)
        self.assertEqual(
            vectors["power_A_above_limit"]["expected"]["A"],
            {
                "code": 103,
                "cause": "band_profile_power",
                "raster_aligned": True,
            },
        )
        raster = vectors["raster_C_inquiry"]["expected"]["C"]
        self.assertFalse(raster["raster_aligned"])
        self.assertEqual(
            raster["channels"], [[3_802_500_000, 3_810_000_000]]
        )
        self.assertEqual(vectors["raster_C_grant"]["expected"]["C"]["code"], 0)
        for target in plan.PROFILE_KEYS:
            self.assertEqual(
                vectors["control_unregistered"]["expected"][target]["cause"],
                "invalid_registration",
            )

    def test_binding_changes_only_local_identifier(self) -> None:
        for vector in plan.build_vectors(self.profiles):
            first = plan.bind_vector(vector, "first")
            second = plan.bind_vector(vector, "second")
            self.assertEqual(first.pop("cbsdId"), "first")
            self.assertEqual(second.pop("cbsdId"), "second")
            self.assertEqual(first, second)

    def test_resources_are_independent_across_instances_and_runs(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            first = plan.plan_resources("run1", root / "run1", self.config)
            second = plan.plan_resources("run2", root / "run2", self.config)
            self.assertEqual(len(first), 6)
            for attr in ("instance_id", "container", "volume", "database_path", "profile_path"):
                a = {getattr(r, attr) for r in first.values()}
                b = {getattr(r, attr) for r in second.values()}
                self.assertEqual(len(a), 6)
                self.assertFalse(a & b)
            first["B0"].volume = first["A0"].volume
            with self.assertRaisesRegex(ValueError, "volume"):
                plan.assert_independent(first)

    def test_schedule_is_reproducible_and_blocked(self) -> None:
        schedule = plan.build_schedule(self.config)
        self.assertEqual(schedule, plan.build_schedule(copy.deepcopy(self.config)))
        self.assertEqual(len(schedule), 10)
        for repeat in range(1, 6):
            block = [s for s in schedule if s["repeat"] == repeat]
            self.assertEqual({s["condition"] for s in block}, {"selective", "joint"})
            self.assertEqual([s["order_in_block"] for s in block], [1, 2])
            self.assertEqual(len({s["seed"] for s in block}), 1)
        self.config["order"] = "fixed"
        fixed = plan.build_schedule(self.config)
        self.assertEqual(
            [s["condition"] for s in fixed[:2]], ["selective", "joint"]
        )

    def test_heartbeat_schedule_respects_server_expirations(self) -> None:
        now = datetime(2026, 1, 1, tzinfo=timezone.utc)
        due, reason = bench.schedule_next(
            sent=100.0, received=100.2, interval=30.0,
            transmit_expire=now + timedelta(seconds=120),
            grant_expire=now + timedelta(seconds=900),
            wall_now=now, safety_margin=5.0,
        )
        self.assertEqual(due, 130.0)
        self.assertEqual(reason, "server_heartbeat_interval")
        due, reason = bench.schedule_next(
            sent=100.0, received=100.2, interval=60.0,
            transmit_expire=now + timedelta(seconds=59),
            grant_expire=now + timedelta(seconds=900),
            wall_now=now, safety_margin=5.0,
        )
        self.assertLess(due, 159.2)
        self.assertEqual(reason, "transmit_expiration")
        due, reason = bench.schedule_next(
            sent=100.0, received=100.2, interval=60.0,
            transmit_expire=None,
            grant_expire=now + timedelta(seconds=20),
            wall_now=now, safety_margin=5.0,
        )
        self.assertLess(due, 120.2)
        self.assertEqual(reason, "grant_expiration")

    def test_published_evidence_cannot_be_output(self) -> None:
        with self.assertRaises(bench.PreparationError):
            bench.safe_output(ROOT / "evidence" / "experiments" / "new")


class HarnessTestCase(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.config = plan.default_config()
        self.config["populations"] = {"A": 2, "B": 2, "C": 2}
        self.profiles, self.plan = bench.make_plan(self.config)
        self.counter = 0

    def make_run(self, condition: str = "selective") -> bench.IntegratedRun:
        self.counter += 1
        run = bench.IntegratedRun(
            config=self.config,
            profiles=self.profiles,
            vectors=self.plan["vectors"],
            item={
                "repeat": 1, "order_in_block": 1,
                "condition": condition, "seed": 1042,
            },
            directory=self.root / f"run{self.counter}",
            certs=self.root / "certs",
            ctx=None,
            image_id="sha256:image",
            run_id=f"test{self.counter}",
        )
        self.addCleanup(run.rec.close)
        return run

    def instance(self, run: bench.IntegratedRun, agent: str = "A") -> bench.Instance:
        inst = run.new_instance(agent, 0)
        inst.client = Mock()
        inst.container_id = f"container-{agent}"
        for device in inst.devices.values():
            device.cbsd_id = f"ibp_fcc/{device.serial}"
            device.registered_id = device.cbsd_id
            device.state = "REGISTERED"
            if device.role == "population":
                device.grant_id = f"grant-{agent}-{device.index}"
                device.active = True
                device.state = "AUTHORIZED"
                now = datetime.now(timezone.utc)
                device.grant_expire = now + timedelta(seconds=900)
                device.transmit_expire = now + timedelta(seconds=60)
        return inst


class RequestTests(HarnessTestCase):
    def test_request_records_target_and_source_instances(self) -> None:
        run = self.make_run()
        a = self.instance(run, "A")
        b = self.instance(run, "B")
        b.client.post.return_value = response("heartbeat", [{}], [103])
        _, row = run.simple(
            b, "heartbeat", {"cbsdId": a.devices[0].cbsd_id},
            "cross_instance", expected=103, source=a,
        )
        self.assertEqual(row["agent"], "B")
        self.assertEqual(row["instance_id"], b.resource.instance_id)
        self.assertEqual(row["source_instance_id"], a.resource.instance_id)
        self.assertEqual(row["http_status"], 200)
        self.assertEqual(row["response_codes"], [103])
        self.assertTrue(row["expected_rejection"])
        self.assertEqual(row["unexpected_sas_failure_count"], 0)
        a.client.post.assert_not_called()
        self.assertTrue(b.client.post.call_args.args[0].startswith(b.base))

    def test_timeout_transport_and_http_failures_are_distinct(self) -> None:
        run = self.make_run()
        inst = self.instance(run)
        inst.client.post.side_effect = [
            httpx.ReadTimeout("timed out"),
            httpx.ConnectError("connection refused"),
            httpx.Response(503, text="unavailable"),
            httpx.Response(200, json={"unexpected": []}),
        ]
        rows = [
            run.simple(inst, "grant", {"cbsdId": "x"}, "test")[1]
            for _ in range(4)
        ]
        self.assertEqual(
            [r["error_type"] for r in rows],
            ["timeout", "transport", "", "protocol"],
        )
        self.assertTrue(all(not r["success"] for r in rows))
        self.assertEqual(rows[2]["http_status"], 503)
        self.assertEqual(inst.tasks, 0)
        summary = evidence.summarize_requests(rows)
        self.assertEqual(summary["timeouts"], 1)
        self.assertEqual(summary["transport_failures"], 1)
        self.assertEqual(summary["http_failures"], 1)
        self.assertEqual(summary["protocol_failures"], 1)

    def test_closed_admission_blocks_new_grants_without_sending(self) -> None:
        run = self.make_run()
        inst = self.instance(run)
        run.quiesce(inst)
        _, row = run.simple(inst, "grant", {"cbsdId": "x"}, "test")
        self.assertFalse(row["sent"])
        self.assertIsNone(row["latency_ms"])
        inst.client.post.assert_not_called()

    def test_quiesce_timeout_is_reported(self) -> None:
        run = self.make_run()
        inst = self.instance(run)
        inst.tasks = 1
        with patch.object(bench.time, "perf_counter", side_effect=[0.0, 1000.0]):
            with self.assertRaises(bench.SystemTimeout):
                run.quiesce(inst)

    def test_enforcement_does_not_change_expectation_after_response(self) -> None:
        run = self.make_run()
        inst = self.instance(run, "A")
        vector = next(v for v in run.vectors if v["vector_id"] == "frequency_B")
        run.vectors = [copy.deepcopy(vector)]
        inst.client.post.side_effect = [
            httpx.Response(
                200,
                json={"grantResponse": [{
                    "grantId": "unexpected",
                    "response": {"responseCode": 0},
                }]},
            ),
            response("relinquishment", [{}]),
        ]
        run.enforce(inst)
        check = run.rec.snapshot("checks")[0]
        self.assertEqual(check["expected"]["code"], 300)
        self.assertEqual(check["observed"]["code"], 0)
        self.assertEqual(check["status"], "fail")
        self.assertEqual(run.vectors[0]["expected"]["A"]["code"], 300)

    def test_heartbeat_uses_returned_interval_and_records_lateness(self) -> None:
        run = self.make_run()
        inst = self.instance(run)
        device = inst.devices[0]
        now = datetime.now(timezone.utc)
        device.grant_expire = now + timedelta(seconds=900)
        device.transmit_expire = now - timedelta(seconds=1)
        device.next_due = time.perf_counter() - 3
        inst.client.post.return_value = httpx.Response(200, json={
            "heartbeatResponse": [{
                "response": {"responseCode": 0},
                "heartbeatInterval": 20,
                "transmitExpireTime": (now + timedelta(seconds=60)).isoformat(),
            }]
        })
        row = run.heartbeat(inst, [device], "periodic_heartbeat")
        self.assertEqual(device.heartbeat_interval, 20.0)
        self.assertEqual(row["late_count"], 1)
        self.assertEqual(row["deadline_violation_count"], 1)

    def test_phases_must_follow_declared_order(self) -> None:
        run = self.make_run()
        with self.assertRaisesRegex(RuntimeError, "invalid phase"):
            with run.phase("replacement"):
                pass
        for name in plan.PHASES:
            with run.phase(name):
                pass
        self.assertEqual([p["phase"] for p in run.phase_records], list(plan.PHASES))
        self.assertTrue(all(p["status"] == "completed" for p in run.phase_records))

    def test_run_deadline_marks_phase_incomplete(self) -> None:
        run = self.make_run()
        with self.assertRaises(bench.RunTimeout):
            with run.phase("provisioning"):
                run.deadline = time.perf_counter() - 1
        self.assertEqual(run.phase_records[0]["status"], "incomplete")


class ReplacementTests(HarnessTestCase):
    def test_planned_withdrawal_relinquishes_before_stopping(self) -> None:
        run = self.make_run()
        inst = self.instance(run, "C")
        calls: list[str] = []

        def post(url: str, json: dict) -> httpx.Response:
            operation = url.rsplit("/", 1)[-1]
            calls.append(operation)
            if operation == "grant":
                raise httpx.ConnectError("stopped")
            return response(operation, json[f"{operation}Request"])

        def stop(instance: bench.Instance, timeout: int) -> dict:
            calls.append("stop")
            self.assertFalse(instance.admission)
            return {"State": {"Running": False, "Status": "exited"}}

        inst.client.post.side_effect = post
        with patch.object(run.docker, "stop", side_effect=stop), \
                patch.object(run, "save_logs"):
            result = run.retire(inst)
        self.assertEqual(calls, ["relinquishment", "deregistration", "stop", "grant"])
        self.assertEqual(result["relinquished_grants"], 2)
        self.assertEqual(result["unresolved_grants"], [])
        self.assertTrue(inst.stopped)
        checks = {c["check"]: c for c in run.rec.snapshot("checks")}
        self.assertEqual(checks["replacement:old_endpoint_unavailable"]["status"], "pass")

    def test_unresolved_relinquishment_is_recorded(self) -> None:
        run = self.make_run()
        inst = self.instance(run, "C")

        def post(url: str, json: dict) -> httpx.Response:
            operation = url.rsplit("/", 1)[-1]
            if operation == "grant":
                raise httpx.ConnectError("stopped")
            items = json[f"{operation}Request"]
            codes = [103] * len(items) if operation == "relinquishment" else None
            return response(operation, items, codes)

        inst.client.post.side_effect = post
        with patch.object(run.docker, "stop", return_value={"State": {"Running": False}}), \
                patch.object(run, "save_logs"):
            result = run.retire(inst)
        self.assertEqual(len(result["unresolved_grants"]), 2)
        checks = {c["check"]: c for c in run.rec.snapshot("checks")}
        self.assertEqual(checks["replacement:grants_handled_before_stop"]["status"], "fail")

    def test_old_endpoint_still_running_aborts_replacement(self) -> None:
        run = self.make_run()
        inst = self.instance(run, "C")

        def post(url: str, json: dict) -> httpx.Response:
            operation = url.rsplit("/", 1)[-1]
            return response(operation, json[f"{operation}Request"])

        inst.client.post.side_effect = post
        with patch.object(run.docker, "stop", return_value={"State": {"Running": True}}), \
                patch.object(run, "save_logs"):
            with self.assertRaises(bench.SystemFailure):
                run.retire(inst)

    def _intervene(self, condition: str) -> tuple[bench.IntegratedRun, dict]:
        run = self.make_run(condition)
        original = {a: self.instance(run, a) for a in plan.AGENTS}

        def snapshot(inst: bench.Instance, label: str) -> dict:
            return {
                **inst.identity(),
                **evidence.stamp(),
                "devices": run.device_snapshot(inst),
                "grants": {
                    d.grant_id: d.cbsd_id for d in inst.devices.values()
                    if d.role == "population" and d.active
                },
                "counts": run.counts(inst),
            }

        def retire(inst: bench.Instance) -> dict:
            now = evidence.stamp()
            inst.stopped = True
            inst.retired = True
            for d in inst.devices.values():
                d.cbsd_id = None
                d.grant_id = None
                d.active = False
            result = {"admission_closed": now, "stopped": now}
            run.procedure.setdefault(inst.agent, {})["withdrawal"] = result
            return result

        def provision(inst: bench.Instance) -> None:
            inst.container_id = f"new-{inst.agent}"
            inst.timing["start"] = evidence.stamp()
            inst.timing["ready"] = evidence.stamp()
            inst.timing["first_sas"] = evidence.stamp()
            for d in inst.devices.values():
                d.cbsd_id = f"replacement/{inst.agent}/{d.index}"
                d.registered_id = d.cbsd_id
                if d.role == "population":
                    d.grant_id = f"new-{inst.agent}-{d.index}"
                    d.active = True
                    d.state = "AUTHORIZED"
                    now = datetime.now(timezone.utc)
                    d.grant_expire = now + timedelta(seconds=900)
                    d.transmit_expire = now + timedelta(seconds=60)
            inst.timing["population_granted"] = evidence.stamp()
            inst.timing["authorization_complete"] = evidence.stamp()
            inst.timing["recovery_snapshot"] = {
                **inst.identity(), "devices": run.device_snapshot(inst),
            }
            inst.timing["provisioned"] = evidence.stamp()
            inst.transition_complete = True

        def enforce(inst: bench.Instance) -> None:
            for name in ("frequency_C", "frequency_C_replacement"):
                vector = next(v for v in run.vectors if v["vector_id"] == name)
                code = vector["expected"][inst.profile.key]["code"]
                run.rec.check(f"enforcement:{name}", code, {"code": code}, True,
                              instance=inst)

        with ExitStack() as stack:
            stack.enter_context(patch.object(run, "snapshot", side_effect=snapshot))
            stack.enter_context(patch.object(run, "retire", side_effect=retire))
            stack.enter_context(patch.object(run, "provision", side_effect=provision))
            stack.enter_context(patch.object(run, "enforce", side_effect=enforce))
            stack.enter_context(patch.object(run, "verify_previous_state_absent"))
            stack.enter_context(patch.object(run, "start_probes"))
            stack.enter_context(patch.object(run, "start_availability"))
            self.config["observation_timeout_sec"] = 0.000001
            run.intervene()
        return run, original

    def test_selective_replacement_preserves_other_instances(self) -> None:
        run, original = self._intervene("selective")
        self.assertIs(run.current["A"], original["A"])
        self.assertIs(run.current["B"], original["B"])
        self.assertFalse(original["A"].stopped)
        self.assertFalse(original["B"].stopped)
        replacement = run.current["C"]
        self.assertIsNot(replacement, original["C"])
        self.assertEqual(replacement.profile.profile_id, "synth_integrated_c_replacement_20mhz")
        self.assertNotEqual(replacement.resource.volume, original["C"].resource.volume)
        self.assertEqual(run.intervention["restarted_instances"], 1)
        self.assertEqual(run.intervention["affected_devices"], 2)
        self.assertEqual(run.intervention["grants_reestablished"], 2)

    def test_joint_control_replaces_all_instances(self) -> None:
        run, original = self._intervene("joint")
        for agent in plan.AGENTS:
            self.assertIsNot(run.current[agent], original[agent])
        self.assertEqual(run.current["A"].profile.profile_id, "cbrs_winnforum")
        self.assertEqual(run.current["B"].profile.profile_id, "br_anatel_privativa")
        self.assertEqual(run.intervention["restarted_instances"], 3)
        self.assertEqual(run.intervention["affected_devices"], 6)
        self.assertEqual(run.intervention["grants_to_reestablish"], 6)

    def test_provisioning_uses_common_image_and_owned_resources(self) -> None:
        run = self.make_run()
        inst = run.new_instance("C", 1)
        captured = []

        def start(spec: common.DockerRunSpec) -> str:
            captured.append(spec)
            raise RuntimeError("simulated start failure")

        run.network = "owned-network"
        with patch.object(run.docker, "create_volume"), \
                patch.object(run, "docker_start", side_effect=start):
            with self.assertRaises(bench.PreparationError):
                run.provision(inst)
        spec = captured[0]
        self.assertEqual(spec.image, "sha256:image")
        self.assertEqual(spec.data_volume, inst.resource.volume)
        self.assertEqual(spec.network, "owned-network")
        self.assertFalse(spec.remove_existing)
        self.assertEqual(spec.labels[bench.OWNER_LABEL], run.run_id)
        self.assertEqual(spec.band_profile, "synth_integrated_c_replacement_20mhz")

    def test_preparation_failure_is_saved_and_cleaned_up(self) -> None:
        run = self.make_run()
        with patch.object(run.docker, "create_network",
                          side_effect=RuntimeError("docker unavailable")), \
                patch.object(run.docker, "cleanup", return_value=[]) as cleanup:
            result = run.execute()
        self.assertEqual(result["status"], "incomplete")
        self.assertEqual(result["failure_class"], "preparation")
        cleanup.assert_called_once()
        saved = json.loads((run.directory / "run.json").read_text(encoding="utf-8"))
        self.assertEqual(saved["status"], "incomplete")
        self.assertTrue((run.directory / "checksums.json").is_file())


class CleanupTests(HarnessTestCase):
    def test_cleanup_removes_only_owned_resources(self) -> None:
        run = self.make_run()
        docker = run.docker
        docker.containers = ["owned-container", "foreign-container"]
        docker.volumes = ["owned-volume"]
        docker.networks = ["owned-network"]
        removed: list[list[str]] = []

        def inspect(kind: str, name: str, missing_ok: bool = False) -> dict:
            owner = "someone-else" if name.startswith("foreign") else run.run_id
            labels = {bench.OWNER_LABEL: owner}
            if kind == "container":
                return {"Id": f"id-{name}", "Config": {"Labels": labels}}
            return {"Labels": labels}

        def command(args: list[str], **kwargs):
            removed.append(args)
            return subprocess.CompletedProcess(args, 0, "", "")

        with patch.object(docker, "inspect", side_effect=inspect), \
                patch.object(docker, "command", side_effect=command):
            errors = docker.cleanup()
        self.assertEqual(len(errors), 1)
        self.assertIn("unowned", errors[0])
        self.assertEqual(removed, [
            ["container", "rm", "-f", "-v", "id-owned-container"],
            ["volume", "rm", "owned-volume"],
            ["network", "rm", "owned-network"],
        ])
        self.assertEqual(docker.containers, ["foreign-container"])

    def test_docker_wrapper_preserves_legacy_and_supports_owned_start(self) -> None:
        base = dict(image="image", name="name", host_port=21000, certs_dir=self.root)
        completed = subprocess.CompletedProcess([], 0, "container-id\n", "")
        with patch.object(common, "docker_rm") as remove, \
                patch.object(common.subprocess, "run", return_value=completed) as execute:
            common.docker_run(common.DockerRunSpec(**base))
            remove.assert_called_once_with("name")
            remove.reset_mock()
            common.docker_run(common.DockerRunSpec(
                **base, data_volume="volume", network="network",
                labels={"owner": "run"}, remove_existing=False, timeout_sec=7,
            ))
            remove.assert_not_called()
            command = execute.call_args.args[0]
            self.assertIn("volume:/data", command)
            self.assertIn("owner=run", command)
            self.assertEqual(command[command.index("--network") + 1], "network")
            self.assertEqual(execute.call_args.kwargs["timeout"], 7)


class EvidenceTests(HarnessTestCase):
    def state(self) -> dict:
        return {
            "instance_id": "a0",
            "grants": {"g1": "c1"},
            "registrations": ["c1"],
            "container_id": "container",
            "started_at": "start",
            "restart_count": 0,
            "running": True,
            "configuration_sha256": "config",
            "profile_sha256": "profile",
            "image_id": "image",
            "persisted": {"registrations": ["c1"], "grants": {"g1": "c1"}},
        }

    def rows(self) -> list[dict]:
        rows = []
        for start in (1.0, 11.0, 21.0):
            for i in range(2):
                rows.append({
                    "sequence": len(rows) + 1,
                    "agent": "A",
                    "instance_id": "a0",
                    "profile_id": "cbrs_winnforum",
                    "phase": "concurrent",
                    "operation": "heartbeat",
                    "purpose": "periodic_heartbeat",
                    "sent": True,
                    "success": True,
                    "item_count": 1,
                    "success_count": 1,
                    "latency_kind": "individual",
                    "latency_ms": 10.0 + i,
                    "http_status": 200,
                    "request_items": [{"grantId": "g1"}],
                    "response_codes": [0],
                    "start_monotonic_s": start + i,
                    "end_monotonic_s": start + i + 0.1,
                })
        return rows

    def assess(self, after: dict | None = None, rows: list[dict] | None = None) -> dict:
        before = self.state()
        return evidence.assess_continuity(
            before=before,
            after=copy.deepcopy(before) if after is None else after,
            requests=self.rows() if rows is None else rows,
            windows={"before": (0, 10), "during": (10, 20), "after": (20, 30)},
            min_observations=2,
        )

    def test_continuity_passes_with_preserved_state_and_observations(self) -> None:
        report = self.assess()
        self.assertEqual(report["status"], "pass")
        self.assertEqual(report["grants_preserved"], 1)
        self.assertTrue(report["heartbeat_observed_during_intervention"])

    def test_missing_observations_are_inconclusive(self) -> None:
        rows = [r for r in self.rows() if not 10 <= r["start_monotonic_s"] < 20]
        report = self.assess(rows=rows)
        self.assertEqual(report["status"], "inconclusive")
        self.assertIn("during:insufficient_sas_observations", report["insufficient"])
        self.assertEqual(
            report["heartbeat_during_status"], "inconclusive_no_heartbeat_observation"
        )

    def test_other_instance_requests_do_not_prove_continuity(self) -> None:
        rows = self.rows()
        for row in rows:
            row["instance_id"] = "b0"
        self.assertEqual(self.assess(rows=rows)["status"], "inconclusive")

    def test_continuity_detects_state_restart_and_configuration_changes(self) -> None:
        after = self.state()
        after["grants"] = {}
        after["registrations"] = []
        after["restart_count"] = 1
        after["configuration_sha256"] = "changed"
        report = self.assess(after=after)
        self.assertEqual(report["status"], "fail")
        for failure in (
            "grants_lost", "registrations_lost", "restart_count_changed",
            "configuration_sha256_changed",
        ):
            self.assertIn(failure, report["failures"])

    def test_failure_crossing_intervention_boundary_is_detected(self) -> None:
        rows = self.rows()
        crossing = copy.deepcopy(rows[0])
        crossing.update({
            "start_monotonic_s": 19.5,
            "end_monotonic_s": 20.5,
            "success": False,
            "error_type": "timeout",
        })
        rows.append(crossing)
        report = self.assess(rows=rows)
        self.assertEqual(report["status"], "fail")
        self.assertIn("during:crossing_request_failures", report["failures"])

    def test_metrics_separate_individual_batch_and_instances(self) -> None:
        rows = self.rows()[:2]
        batch = copy.deepcopy(rows[0])
        batch.update({"latency_kind": "batch", "item_count": 3, "latency_ms": 1000.0})
        other = copy.deepcopy(rows[0])
        other.update({"agent": "B", "instance_id": "b0", "latency_ms": 50.0})
        metrics = evidence.request_metrics([*rows, batch, other])
        self.assertEqual(len(metrics), 2)
        a = next(m for m in metrics if m["agent"] == "A")
        self.assertEqual(a["heartbeat_individual_latency_ms_n"], 2)
        self.assertEqual(a["heartbeat_individual_latency_ms_max"], 11.0)
        self.assertEqual(a["heartbeat_batch_latency_ms_n"], 1)
        self.assertEqual(a["heartbeat_batch_latency_ms_max"], 1000.0)

    def test_memory_preserves_individual_and_aggregate_values(self) -> None:
        samples = [{
            "phase": "concurrent",
            "containers": [
                {"agent": "A", "instance_id": "a0", "memory_bytes": 100},
                {"agent": "B", "instance_id": "b0", "memory_bytes": 200},
            ],
            "aggregate_memory_bytes": 300,
        }]
        metrics = {m["agent"]: m for m in evidence.memory_metrics(samples)}
        self.assertEqual(metrics["A"]["memory_bytes_mean"], 100)
        self.assertEqual(metrics["B"]["memory_bytes_mean"], 200)
        self.assertEqual(metrics["ALL"]["memory_bytes_mean"], 300)

    def test_comparison_retains_failed_runs(self) -> None:
        runs = [
            {"repeat": 1, "condition": "selective", "run_id": "s",
             "status": "completed_with_failures",
             "intervention": {"restarted_instances": 1}},
            {"repeat": 1, "condition": "joint", "run_id": "j",
             "status": "incomplete", "intervention": {}},
        ]
        rows = evidence.compare_runs(runs)
        row = next(r for r in rows if r["metric"] == "restarted_instances")
        self.assertEqual(row["selective_status"], "completed_with_failures")
        self.assertEqual(row["joint_status"], "incomplete")
        self.assertIsNone(row["joint_minus_selective"])

    def test_serialization_and_tamper_detection(self) -> None:
        attempt = self.root / "attempt_1"
        attempt.mkdir()
        run = self.make_run()
        inst = self.instance(run)
        inst.client.post.return_value = response("spectrumInquiry", [{}])
        run.simple(inst, "spectrumInquiry", {"cbsdId": "x"}, "test")
        run.rec.close()

        target = attempt / "runs" / "r001_selective"
        target.parent.mkdir()
        run.directory.rename(target)
        item = dict(run.item)
        result = {
            **item,
            "run_id": run.run_id,
            "status": "incomplete",
            "instances": [inst.identity()],
            "phases": [],
            "directory": str(target),
        }
        evidence.atomic_json(target / "run.json", result)
        evidence.atomic_json(target / "checksums.json", evidence.checksums(target))
        small_plan = {"schedule": [item]}
        evidence.atomic_json(attempt / "plan.json", small_plan)
        evidence.atomic_json(attempt / "manifest.json", {
            "plan_sha256": plan.canonical_hash(small_plan),
            "runs": [bench.run_row(result)],
        })
        stored = evidence.read_jsonl(target / "requests.jsonl")
        self.assertEqual(len(stored), 1)
        self.assertTrue(stored[0]["timestamp_utc"].endswith("Z"))
        self.assertEqual(validator.validate(attempt)["integrity"], "pass")

        with (target / "requests.jsonl").open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(stored[0]) + "\n")
        report = validator.validate(attempt)
        self.assertEqual(report["integrity"], "fail")
        self.assertTrue(any("checksum mismatch" in e for e in report["errors"]))

    def test_recorder_refuses_to_overwrite_existing_evidence(self) -> None:
        run = self.make_run()
        with self.assertRaises(FileExistsError):
            evidence.Recorder(run.directory, {})

    def test_frozen_plan_rejects_changed_configuration(self) -> None:
        path = self.root / "frozen.json"
        bench.freeze_plan(path, self.plan)
        bench.freeze_plan(path, copy.deepcopy(self.plan))
        changed = copy.deepcopy(self.plan)
        changed["configuration"]["seed"] += 1
        with self.assertRaises(bench.PreparationError):
            bench.freeze_plan(path, changed)

    def test_resume_keeps_completed_unfavorable_runs(self) -> None:
        attempt = self.root / "attempt_1"
        evidence.atomic_json(attempt / "manifest.json", {"plan_sha256": "hash"})
        for condition, status in (("selective", "completed_with_failures"),
                                  ("joint", "incomplete")):
            evidence.atomic_json(
                attempt / "runs" / condition / "run.json",
                {
                    "repeat": 1, "condition": condition, "status": status,
                    "failure_class": (
                        "interrupted" if status == "incomplete" else "measured_system"
                    ),
                },
            )
        completed = bench.previous_completed(self.root, "hash")
        self.assertEqual(set(completed), {"r001_selective"})
        with self.assertRaises(bench.PreparationError):
            bench.previous_completed(self.root, "different")

    def test_stage_is_opt_in(self) -> None:
        script = (ROOT / "scripts" / "lib" / "run_campaign.sh").read_text(encoding="utf-8")
        all_stages = script.split("stage_all() {", 1)[1].split("\n}", 1)[0]
        self.assertNotIn("stage_integrated_band_profile", all_stages)
        entry = (ROOT / "scripts" / "evaluate.sh").read_text(encoding="utf-8")
        self.assertIn("integrated_band_profile", entry)


class MeasurementCorrectionTests(HarnessTestCase):
    def execute_with(self, exc: BaseException) -> tuple[bench.IntegratedRun, dict]:
        run = self.make_run()
        with patch.object(run.docker, "create_network", return_value="network"), \
                patch.object(bench.socket, "socket"), \
                patch.object(run, "provision", side_effect=exc), \
                patch.object(run.docker, "cleanup", return_value=[]):
            result = run.execute()
        return run, result

    def store(self, result: dict, name: str = "attempt_1",
              plan_hash: str = "hash") -> Path:
        attempt = self.root / name
        evidence.atomic_json(attempt / "manifest.json", {"plan_sha256": plan_hash})
        target = attempt / "runs" / result["run_id"]
        target.parent.mkdir(parents=True, exist_ok=True)
        Path(result["directory"]).rename(target)
        result = {**result, "directory": str(target)}
        evidence.atomic_json(target / "run.json", result)
        return target

    def test_system_failure_is_retained_on_resume(self) -> None:
        _, result = self.execute_with(bench.SystemFailure("authorization failed"))
        self.assertEqual(result["status"], "system_failed")
        self.assertEqual(result["failure_class"], "measured_system")
        self.assertFalse(result["resume_eligible"])
        self.assertIsNone(result["intervention"].get("operational_recovery_s"))
        self.assertTrue(result["unavailable_metrics"])
        self.store(result)
        retained = bench.previous_completed(self.root, "hash")
        self.assertEqual(retained["r001_selective"]["run_id"], result["run_id"])

    def test_system_timeout_is_retained(self) -> None:
        _, result = self.execute_with(bench.SystemTimeout("readiness timeout"))
        self.assertEqual(result["status"], "system_timeout")
        self.assertEqual(result["failure_class"], "system_timeout")
        self.store(result)
        self.assertIn("r001_selective", bench.previous_completed(self.root, "hash"))

    def test_external_interruption_is_eligible_for_resume(self) -> None:
        _, result = self.execute_with(KeyboardInterrupt())
        self.assertEqual(result["status"], "incomplete")
        self.assertEqual(result["failure_class"], "interrupted")
        self.assertTrue(result["resume_eligible"])
        target = self.store(result)
        self.assertEqual(bench.previous_completed(self.root, "hash"), {})
        self.assertTrue((target / "run.json").is_file())

    def test_infrastructure_timeout_is_distinct(self) -> None:
        _, result = self.execute_with(subprocess.TimeoutExpired(["docker", "run"], 1))
        self.assertEqual(result["failure_class"], "infrastructure_timeout")
        self.assertTrue(result["resume_eligible"])

    def test_campaign_resume_does_not_repeat_system_failure(self) -> None:
        config = copy.deepcopy(self.config)
        config.update({
            "repeats": 1, "conditions": ["selective"],
            "thermal_gate": False, "cooldown_sec": 0,
        })
        profiles, campaign_plan = bench.make_plan(config)
        certs = self.root / "certs"
        certs.mkdir()
        for name in ("ca.cert", "domain_proxy.cert", "domain_proxy.key",
                     "server.cert", "server.key"):
            (certs / name).write_text("test", encoding="utf-8")
        out = self.root / "campaign"
        out.mkdir()
        calls = []

        def fail(run: bench.IntegratedRun) -> dict:
            calls.append(run.run_id)
            with patch.object(run.docker, "create_network", return_value="network"), \
                    patch.object(bench.socket, "socket"), \
                    patch.object(run, "provision",
                                 side_effect=bench.SystemFailure("failed")):
                return original_execute(run)

        original_execute = bench.IntegratedRun.execute
        args = bench.parse_args([])
        with ExitStack() as stack:
            stack.enter_context(patch.object(bench, "build_mtls_context", return_value=None))
            stack.enter_context(patch.object(
                bench.subprocess, "run",
                return_value=subprocess.CompletedProcess([], 0, "sha256:image\n", ""),
            ))
            stack.enter_context(patch.object(
                bench, "capture_manifest",
                return_value={"git": {"commit": "abc"}, "script_hashes": {}},
            ))
            stack.enter_context(patch.object(bench, "image_digest", return_value=None))
            stack.enter_context(patch.object(bench, "cleanup_previous_attempts"))
            stack.enter_context(patch.object(bench.IntegratedRun, "execute", fail))
            first = bench.execute_campaign(args, config, profiles, campaign_plan, certs, out)
            args.resume = True
            second = bench.execute_campaign(args, config, profiles, campaign_plan, certs, out)

        self.assertEqual(first, 3)
        self.assertEqual(second, 3)
        self.assertEqual(len(calls), 1)
        report = validator.validate(out)
        self.assertEqual(report["integrity"], "pass")
        self.assertEqual(report["functional_outcome"], "violations_observed")

    def test_preserved_and_reestablished_devices_are_distinct(self) -> None:
        run = self.make_run()
        old = self.instance(run, "A")
        before = {**old.identity(), "devices": run.device_snapshot(old)}
        preserved = evidence.compare_devices(before, copy.deepcopy(before))["population"]
        self.assertEqual(preserved["grants_preserved"], 2)
        self.assertEqual(preserved["registrations_preserved"], 2)
        self.assertEqual(preserved["grants_reestablished"], 0)

        new = run.new_instance("A", 1)
        for d in new.devices.values():
            d.cbsd_id = f"different-server-id-{d.index}"
            d.registered_id = d.cbsd_id
            if d.role == "population":
                d.grant_id = f"different-grant-{d.index}"
                d.active = True
                d.state = "GRANTED"
        new.devices[0].state = "AUTHORIZED"
        now = datetime.now(timezone.utc)
        new.devices[0].grant_expire = now + timedelta(seconds=900)
        new.devices[0].transmit_expire = now + timedelta(seconds=60)
        after = {**new.identity(), "devices": run.device_snapshot(new)}
        comparison = evidence.compare_devices(before, after)
        population = comparison["population"]
        self.assertEqual(population["grants_preserved"], 0)
        self.assertEqual(population["grants_reestablished"], 2)
        self.assertEqual(population["registrations_reestablished"], 2)
        self.assertEqual(population["devices_reauthorized"], 1)
        self.assertEqual(population["devices_not_reauthorized"], 1)
        self.assertEqual(population["devices_not_reauthorized_indices"], [1])
        self.assertEqual(population["registered_before"], 2)
        self.assertEqual(comparison["auxiliary"]["registered_before"], 3)

    def test_snapshot_uses_recorded_identifiers(self) -> None:
        run = self.make_run()
        inst = self.instance(run, "A")
        inst.devices[0].cbsd_id = "arbitrary-id"
        inst.devices[0].registered_id = "arbitrary-id"
        container = {
            "Id": "container-A",
            "State": {"Running": True, "StartedAt": "start"},
            "RestartCount": 0,
            "Image": "sha256:image",
        }
        profile = Path(inst.resource.profile_path)
        profile.parent.mkdir(parents=True, exist_ok=True)
        profile.write_text("{}", encoding="utf-8")
        db = {
            "registrations": ["arbitrary-id", inst.devices[-1].cbsd_id],
            "grants": {"grant-A-0": "arbitrary-id"},
            "grant_details": {"grant-A-0": {}},
        }
        with patch.object(run.docker, "owned", return_value=container), \
                patch.object(run.docker, "command"), \
                patch.object(run, "read_db", return_value=db):
            snapshot = run.snapshot(inst, "test")
        self.assertEqual(snapshot["persisted"]["registrations"], ["arbitrary-id"])
        self.assertEqual(
            snapshot["persisted_auxiliary"]["registrations"],
            [inst.devices[-1].cbsd_id],
        )

    def test_unknown_snapshot_is_observation_error(self) -> None:
        run = self.make_run()
        inst = self.instance(run)
        before = {
            **inst.identity(),
            "grants": {"g": "c"},
            "registrations": ["c"],
            "container_id": "id",
            "started_at": "start",
            "restart_count": 0,
            "running": True,
            "configuration_sha256": "x",
            "profile_sha256": "p",
            "image_id": "i",
        }
        after = copy.deepcopy(before)
        after.update({"running": False, "snapshot_error": "docker unavailable",
                      "container_id": None})
        report = evidence.assess_continuity(
            before=before, after=after, requests=[],
            windows={"during": (0, 1)}, min_observations=1,
        )
        self.assertEqual(report["status"], "inconclusive")
        self.assertIn("container_id_unknown", report["observation_errors"])
        self.assertNotIn("container_not_running", report["failures"])

    def test_absence_of_independent_probes(self) -> None:
        report = evidence.availability_summary(
            [], 10.0, 20.0, probe_interval=1.0, min_observations=3,
        )
        self.assertEqual(report["endpoint"]["status"], "insufficient_data")
        self.assertEqual(report["sas"]["status"], "insufficient_data")
        self.assertIsNone(report["sas"]["unavailable_samples"])
        self.assertIsNone(report["sas"]["exact_unavailability_s"])
        self.assertEqual(report["max_observation_gap_s"], 10.0)

    def test_probe_bounds_and_planned_unavailability(self) -> None:
        probes = []
        for i, available in enumerate((True, False, False, True)):
            probes.append({
                "sequence": i + 1,
                "start_monotonic_s": 10.0 + i,
                "end_monotonic_s": 10.1 + i,
                "endpoint_available": available,
                "sas_available": available,
                "planned_transition": not available,
            })
        report = evidence.availability_summary(
            probes, 10.0, 14.0, probe_interval=1.0, min_observations=3,
        )
        sas = report["sas"]
        self.assertEqual(sas["status"], "unavailability_observed")
        self.assertEqual(sas["unexpected_unavailable_samples"], 0)
        self.assertAlmostEqual(sas["episodes"][0]["lower_bound_s"], 0.9)
        self.assertAlmostEqual(sas["episodes"][0]["upper_bound_s"], 3.1)
        self.assertFalse(bench.has_system_observation([], [], [], probes))

        available = evidence.availability_summary(
            [dict(p, endpoint_available=True, sas_available=True) for p in probes],
            10.0, 14.0, probe_interval=1.0, min_observations=3,
        )
        self.assertEqual(available["sas"]["status"], "no_failure_observed")
        self.assertIsNone(available["sas"]["exact_unavailability_s"])

    def test_independent_probe_observes_stopped_instance(self) -> None:
        run = self.make_run()
        inst = self.instance(run, "A")
        inst.retired = True
        inst.stopped = True
        client = Mock()
        client.get.side_effect = httpx.ConnectError("stopped")
        client.post.side_effect = httpx.ConnectError("stopped")
        row = run.availability_once("A", client)
        self.assertFalse(row["endpoint_available"])
        self.assertFalse(row["sas_available"])
        self.assertTrue(row["sas_request_sent"])
        self.assertEqual(row["sas_observation"], "unavailable")
        self.assertTrue(row["planned_transition"])
        self.assertEqual(inst.tasks, 0)

    def pair(self) -> list[dict]:
        runs = []
        for condition, value in (("selective", 2.0), ("joint", 5.0)):
            runs.append({
                "repeat": 1,
                "condition": condition,
                "run_id": condition,
                "seed": 1042,
                "status": "completed",
                "pairing_sha256": "same",
                "image_id": "image",
                "commit": "commit",
                "intervention": {
                    "restarted_instances": 1 if condition == "selective" else 3,
                    "operational_recovery_s": value,
                    "metric_states": {"operational_recovery_s": "observed"},
                    "logical_agents": {
                        a: {
                            "successful_sas_requests": 10,
                            "observation_status": "sufficient",
                        }
                        for a in ("A", "B")
                    },
                },
            })
        return runs

    @staticmethod
    def metric(rows: list[dict], name: str) -> dict:
        return next(r for r in rows if r["metric"] == name)

    def test_paired_comparison_eligibility(self) -> None:
        runs = self.pair()
        rows = evidence.compare_runs(runs)
        row = self.metric(rows, "operational_recovery_s")
        self.assertTrue(row["eligible"])
        self.assertEqual(row["joint_minus_selective"], 3.0)
        self.assertEqual(row["block_id"], "r001")

        runs[1]["pairing_sha256"] = "different"
        rows = evidence.compare_runs(runs)
        row = self.metric(rows, "operational_recovery_s")
        self.assertFalse(row["eligible"])
        self.assertIn("pairing_sha256_mismatch", row["ineligibility_reason"])
        self.assertIsNone(row["joint_minus_selective"])

    def test_inconclusive_pair_excludes_observation_metrics(self) -> None:
        runs = self.pair()
        runs[1]["status"] = "inconclusive"
        rows = evidence.compare_runs(runs)
        row = self.metric(rows, "A.successful_sas_requests")
        self.assertFalse(row["eligible"])
        self.assertEqual(row["joint"], 10)
        self.assertIn("joint:inconclusive_run", row["ineligibility_reason"])

    def test_partial_and_censored_metrics_are_not_compared(self) -> None:
        runs = self.pair()
        runs[1]["status"] = "system_timeout"
        runs[1]["intervention"]["metric_states"]["operational_recovery_s"] = "censored"
        rows = evidence.compare_runs(runs)
        row = self.metric(rows, "operational_recovery_s")
        self.assertFalse(row["eligible"])
        self.assertEqual(row["joint_measurement"], "censored")
        self.assertIsNone(row["joint_minus_selective"])
        reliability = self.metric(rows, "system_failure")
        self.assertTrue(reliability["eligible"])
        self.assertEqual(reliability["joint"], 1)


class RunReplacementTests(ReplacementTests):
    def test_recovery_precedes_post_validation(self) -> None:
        run, _ = self._intervene("selective")
        c = run.intervention["per_agent"]["C"]
        m = c["milestones"]
        self.assertLessEqual(
            m["population_recovered"]["monotonic_s"],
            m["authorization_recovered"]["monotonic_s"],
        )
        self.assertLessEqual(
            m["authorization_recovered"]["monotonic_s"],
            m["post_validation_start"]["monotonic_s"],
        )
        self.assertLessEqual(
            run.intervention["operational_recovery_s"],
            run.intervention["authorization_recovery_s"],
        )
        self.assertLessEqual(
            run.intervention["authorization_recovery_s"],
            run.intervention["total_procedure_duration_s"],
        )
        self.assertEqual(
            run.intervention["operational_end"],
            m["authorization_recovered"],
        )
        saved = json.loads(
            (run.directory / "devices_before_intervention.json").read_text(encoding="utf-8")
        )
        self.assertEqual(saved["C"]["devices"][0]["grant_id"], "grant-C-0")

    def test_selective_preserves_a_and_b_grants(self) -> None:
        run, _ = self._intervene("selective")
        self.assertEqual(run.intervention["preserved_instances"], ["A", "B"])
        for a in ("A", "B"):
            logical = run.intervention["logical_agents"][a]
            self.assertEqual(logical["restarts"], 0)
            self.assertEqual(logical["grants_preserved"], 2)
            self.assertEqual(logical["grants_reestablished"], 0)
            self.assertFalse(logical["profile_change_required"])

    def test_joint_observes_same_logical_group(self) -> None:
        run, _ = self._intervene("joint")
        self.assertEqual(run.intervention["preserved_instances"], [])
        self.assertEqual(run.intervention["comparison_group"], ["A", "B"])
        for a in ("A", "B"):
            logical = run.intervention["logical_agents"][a]
            self.assertTrue(logical["restarted"])
            self.assertFalse(logical["profile_change_required"])
            self.assertEqual(logical["grants_preserved"], 0)
            self.assertEqual(logical["grants_reestablished"], 2)
            self.assertEqual(logical["devices_reauthorized"], 2)


class RegistrationGenerationTests(HarnessTestCase):
    def scenario(self, *, inherited: bool = False) -> tuple:
        run = self.make_run()
        old = self.instance(run, "A")
        old.container_id = "old-container"
        run.intervention = {
            "before": {"A": {**old.identity(), "devices": run.device_snapshot(old)}}
        }
        new = run.new_instance("A", 1)
        db = {"registrations": [], "grants": {}, "grant_details": {}, "all_grant_ids": []}
        if inherited:
            d = old.devices[0]
            db["registrations"].append(d.cbsd_id)
            db["grants"][d.grant_id] = d.cbsd_id
            db["all_grant_ids"].append(d.grant_id)
            db["grant_details"][d.grant_id] = {"authorized": True}
        order = []
        counter = [0]

        def read_db(inst):
            self.assertIs(inst, new)
            self.assertEqual(inst.resource.generation, 1)
            order.append(("db", len(db["registrations"])))
            return copy.deepcopy(db)

        def post(url, json=None):
            if "/admin/" in url:
                return httpx.Response(200, json={})
            operation = url.rsplit("/", 1)[-1]
            items = json[f"{operation}Request"]
            order.append((operation, [i.get("cbsdId") for i in items]))
            results = []
            future = (datetime.now(timezone.utc) + timedelta(seconds=300)).isoformat()
            for item in items:
                cid = item.get("cbsdId")
                result = {"response": {"responseCode": 0}}
                if operation == "registration":
                    cid = f"{item['fccId']}/{item['cbsdSerialNumber']}"
                    if cid not in db["registrations"]:
                        db["registrations"].append(cid)
                    result["cbsdId"] = cid
                elif operation == "grant":
                    counter[0] += 1
                    gid = f"grant/new-{counter[0]}"
                    db["grants"][gid] = cid
                    db["all_grant_ids"].append(gid)
                    db["grant_details"][gid] = {"authorized": False}
                    result.update({
                        "grantId": gid, "heartbeatInterval": 60,
                        "grantExpireTime": future,
                    })
                elif operation == "heartbeat":
                    gid = item.get("grantId")
                    if db["grants"].get(gid) != cid:
                        result = {"response": {"responseCode": 103}}
                    else:
                        db["grant_details"][gid]["authorized"] = True
                        result.update({"heartbeatInterval": 60, "transmitExpireTime": future})
                elif operation == "spectrumInquiry":
                    if cid not in db["registrations"]:
                        result = {"response": {"responseCode": 103}}
                results.append(result)
            return httpx.Response(200, json={f"{operation}Response": results})

        client = Mock()
        client.post.side_effect = post
        configuration = {
            "image_id": run.image_id,
            "environment": {
                "SAS_DATABASE_PATH": new.resource.database_path,
                "BAND_PROFILE": new.profile.profile_id,
                "SAS_TLS_CLIENT_AUTH": "required",
                "BAND_PROFILE_FILE": "/config/band_profile.json",
            },
            "mounts": [{
                "type": "volume", "name": new.resource.volume, "destination": "/data",
            }],
        }

        def command(args, **kwargs):
            self.assertEqual(args, [
                "container", "exec", new.resource.container,
                "sha256sum", "/config/band_profile.json",
            ])
            return subprocess.CompletedProcess(
                [], 0, common.sha256_file(Path(new.resource.profile_path)) + "\n", ""
            )

        def start_heartbeats(inst):
            self.assertIs(inst, new)
            self.assertIs(inst.client, client)
            self.assertIn("recovery_snapshot", inst.timing)
            order.append(("start_heartbeats", inst.resource.generation))

        with ExitStack() as stack:
            for target, name in ((subprocess, "run"), (subprocess, "Popen")):
                stack.enter_context(patch.object(
                    target, name,
                    side_effect=AssertionError("real subprocess forbidden in synthetic scenario")))
            stack.enter_context(patch.object(run.docker, "create_volume"))
            stack.enter_context(patch.object(run, "docker_start", return_value="new-container"))
            stack.enter_context(patch.object(bench, "wait_http_200", return_value=(True, 1, None)))
            stack.enter_context(patch.object(bench.httpx, "Client", return_value=client))
            stack.enter_context(patch.object(run.docker, "owned", return_value={}))
            stack.enter_context(patch.object(run.docker, "command", side_effect=command))
            stack.enter_context(patch.object(bench, "container_configuration",
                                             return_value=configuration))
            stack.enter_context(patch.object(run, "read_db", side_effect=read_db))
            heartbeats = stack.enter_context(
                patch.object(run, "start_heartbeats", side_effect=start_heartbeats))
            run.provision(new)
            heartbeats.assert_called_once_with(new)
            self.assertIs(new.client, client)
            self.assertEqual(new.baseline_container, configuration)
            self.assertIn("recovery_snapshot", new.timing)
            order.append(("verify_previous_state", new.resource.generation))
            run.verify_previous_state_absent(old, new)
            checks = {c["check"]: c for c in run.rec.snapshot("checks")}

            operations = [entry[0] for entry in order]
            positions = [operations.index(name) for name in (
                "db", "registration", "grant", "heartbeat",
                "start_heartbeats", "verify_previous_state")]
            self.assertEqual(positions, sorted(set(positions)))
            verification = operations.index("verify_previous_state")
            self.assertEqual(operations[verification + 1:],
                             ["db", "spectrumInquiry", "heartbeat"])
            self.assertEqual(order[verification + 1], ("db", len(db["registrations"])))
        return run, old, new, db, order, checks

    def test_same_cbsd_id_in_independent_generations(self) -> None:
        run, old, new, db, order, checks = self.scenario()
        self.assertEqual(old.devices[0].cbsd_id, new.devices[0].cbsd_id)
        self.assertEqual(old.devices[0].serial, new.devices[0].serial)
        self.assertNotEqual(old.resource.instance_id, new.resource.instance_id)
        check = checks["replacement:registration_in_new_generation"]
        self.assertEqual(check["status"], "pass")
        self.assertTrue(check["observed"]["same_cbsd_id"])
        self.assertEqual(check["observed"]["generation"], 1)
        comparison = evidence.compare_devices(
            run.intervention["before"]["A"], new.timing["recovery_snapshot"]
        )["population"]
        self.assertEqual(comparison["registrations_reestablished"], 2)
        self.assertEqual(comparison["registrations_preserved"], 0)

    def test_previous_state_is_checked_before_new_registration(self) -> None:
        run, old, new, db, order, checks = self.scenario()
        self.assertEqual(order[0], ("db", 0))
        self.assertEqual(checks["fresh_state"]["status"], "pass")
        self.assertEqual(checks["replacement:previous_registration_absent"]["status"], "pass")
        self.assertEqual(checks["replacement:previous_grant_absent"]["status"], "pass")
        first_registration = next(
            r["sequence"] for r in run.rec.snapshot("requests")
            if r["operation"] == "registration"
        )
        self.assertLess(
            checks["replacement:previous_registration_absent"]["sequence"],
            first_registration,
        )
        timing = new.timing["initial_state_verification"]
        self.assertTrue(timing["included_in_recovery"])
        self.assertLessEqual(
            timing["end"]["monotonic_s"], new.timing["population_granted"]["monotonic_s"]
        )

    def test_registered_identifier_is_valid_after_replacement(self) -> None:
        _, _, new, _, _, checks = self.scenario()
        check = checks["replacement:current_registration_valid"]
        self.assertEqual(check["status"], "pass")
        self.assertEqual(check["observed"]["codes"], [0])

    def test_previous_grant_does_not_authorize_new_generation(self) -> None:
        run, old, new, _, _, checks = self.scenario()
        check = checks["replacement:previous_grant_heartbeat_rejected"]
        self.assertEqual(check["status"], "pass")
        self.assertEqual(check["observed"]["codes"], [103])
        self.assertEqual(checks["replacement:previous_grants_not_inherited"]["status"], "pass")
        request = next(
            r for r in run.rec.snapshot("requests")
            if r["sequence"] == check["request_ids"][0]
        )
        self.assertEqual(request["request_items"][0]["grantId"], old.devices[0].grant_id)
        self.assertGreaterEqual(
            request["start_monotonic_s"],
            new.timing["authorization_complete"]["monotonic_s"],
        )

    def test_new_grant_is_authorized(self) -> None:
        _, old, new, _, _, checks = self.scenario()
        check = checks["replacement:new_grant_authorized"]
        self.assertEqual(check["status"], "pass")
        self.assertNotEqual(old.devices[0].grant_id, new.devices[0].grant_id)
        self.assertEqual(check["observed"]["authorization_state"], "AUTHORIZED")

    def test_inherited_state_is_detected(self) -> None:
        _, _, _, _, _, checks = self.scenario(inherited=True)
        self.assertEqual(checks["fresh_state"]["status"], "fail")
        self.assertEqual(checks["replacement:previous_registration_absent"]["status"], "fail")
        self.assertEqual(checks["replacement:previous_grant_absent"]["status"], "fail")
        self.assertEqual(checks["replacement:previous_grants_not_inherited"]["status"], "fail")
        self.assertEqual(
            checks["replacement:previous_grant_heartbeat_rejected"]["status"], "fail"
        )


class UnobservedAvailabilityTests(HarnessTestCase):
    def unregistered_probe(self) -> dict:
        run = self.make_run()
        inst = run.new_instance("A", 1)
        inst.transition_complete = True
        client = Mock()
        client.get.return_value = httpx.Response(200, json={})
        row = run.availability_once("A", client)
        client.get.assert_called_once_with(f"{inst.base}/ready")
        client.post.assert_not_called()
        return row

    @staticmethod
    def probe(t: float, *, endpoint: bool = True, sas: bool | None = True) -> dict:
        return {
            "sequence": int(t),
            "start_monotonic_s": t,
            "end_monotonic_s": t + 0.1,
            "endpoint_available": endpoint,
            "sas_available": sas,
            "sas_request_sent": sas is not None,
            "sas_error": "no_registered_population_device" if sas is None else None,
            "planned_transition": False,
        }

    def test_probe_without_registered_device(self) -> None:
        row = self.unregistered_probe()
        self.assertIsNone(row["sas_available"])
        self.assertFalse(row["sas_request_sent"])
        self.assertEqual(row["sas_error"], "no_registered_population_device")
        self.assertEqual(row["sas_observation"], "no_registered_population_device")
        self.assertEqual(row["population_registered"], 0)
        self.assertEqual(row["population_authorized"], 0)

    def test_endpoint_available_without_registered_population(self) -> None:
        row = self.unregistered_probe()
        self.assertTrue(row["endpoint_available"])
        report = evidence.availability_summary(
            [row], row["start_monotonic_s"], row["end_monotonic_s"] + 1,
            probe_interval=1, min_observations=1,
        )
        self.assertEqual(report["endpoint"]["status"], "no_failure_observed")
        self.assertEqual(report["sas"]["status"], "insufficient_data")
        self.assertEqual(report["population_operation"]["without_registered_population"], 1)
        self.assertEqual(report["population_operation"]["without_authorized_population"], 1)

    def test_unobserved_sas_does_not_create_unavailability(self) -> None:
        probes = [
            self.probe(10, sas=None),
            self.probe(11, sas=True),
            self.probe(12, sas=None),
            self.probe(13, sas=None),
        ]
        report = evidence.availability_summary(
            probes, 10, 14, probe_interval=1, min_observations=1,
        )
        sas = report["sas"]
        self.assertEqual(sas["available_samples"], 1)
        self.assertEqual(sas["unavailable_samples"], 0)
        self.assertEqual(sas["episodes"], [])
        self.assertEqual(sas["valid_observations"], 1)
        self.assertEqual(sas["unobserved_samples"], 3)
        self.assertEqual(report["sas_not_sent_no_registered_device"], 3)
        self.assertAlmostEqual(sas["temporal_coverage_fraction"], 0.1 / 4)
        self.assertFalse(bench.has_system_observation([], [], [], probes))

        probes[0] = self.probe(10, sas=False)
        report = evidence.availability_summary(
            probes, 10, 14, probe_interval=1, min_observations=1,
        )
        episode = report["sas"]["episodes"][0]
        self.assertEqual(episode["samples"], 1)
        self.assertTrue(episode["bounded_after"])
        self.assertAlmostEqual(episode["upper_bound_s"], 1.1)

    def test_endpoint_and_sas_sufficiency_are_independent(self) -> None:
        probes = [
            self.probe(10, sas=None),
            self.probe(11, sas=None),
            self.probe(12, sas=True),
        ]
        report = evidence.availability_summary(
            probes, 10, 14, probe_interval=1, min_observations=2,
        )
        self.assertTrue(report["endpoint"]["sufficient_observations"])
        self.assertEqual(report["endpoint"]["valid_observations"], 3)
        self.assertFalse(report["sas"]["sufficient_observations"])
        self.assertEqual(report["sas"]["valid_observations"], 1)

        runs = MeasurementCorrectionTests.pair(self)
        for run in runs:
            logical = run["intervention"]["logical_agents"]["A"]
            logical["temporal_coverage_fraction"] = report["sas"]["temporal_coverage_fraction"]
            logical["observation_status"] = "insufficient_data"
        row = MeasurementCorrectionTests.metric(
            evidence.compare_runs(runs), "A.temporal_coverage_fraction"
        )
        self.assertFalse(row["eligible"])
        self.assertIn("insufficient_observations", row["ineligibility_reason"])


if __name__ == "__main__":
    unittest.main()
