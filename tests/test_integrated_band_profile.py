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
for _path in (ROOT, LOAD_DIR, ROOT / "analysis"):
    if str(_path) not in sys.path:
        sys.path.insert(0, str(_path))

import httpx  # noqa: E402

import common  # noqa: E402
import integrated_band_profile_bench as bench  # noqa: E402
import integrated_band_profile_evidence as evidence  # noqa: E402
import integrated_band_profile_plan as plan  # noqa: E402
import validate_integrated_band_profile as validator  # noqa: E402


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
            device.state = "REGISTERED"
            if device.role == "population":
                device.grant_id = f"grant-{agent}-{device.index}"
                device.active = True
                device.state = "AUTHORIZED"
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
            with self.assertRaises(bench.RunTimeout):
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
                "grants": {
                    d.grant_id: d.cbsd_id for d in inst.devices.values()
                    if d.role == "population" and d.active
                },
                "counts": run.counts(inst),
            }

        def retire(inst: bench.Instance) -> dict:
            now = evidence.stamp()
            inst.stopped = True
            for d in inst.devices.values():
                d.cbsd_id = None
                d.grant_id = None
                d.active = False
            return {"admission_closed": now, "stopped": now}

        def provision(inst: bench.Instance) -> None:
            inst.container_id = f"new-{inst.agent}"
            inst.timing["ready"] = evidence.stamp()
            inst.timing["first_sas"] = evidence.stamp()
            for d in inst.devices.values():
                d.cbsd_id = f"ibp_fcc/{d.serial}"
                if d.role == "population":
                    d.grant_id = f"new-{inst.agent}-{d.index}"
                    d.active = True
                    d.state = "AUTHORIZED"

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
            stack.enter_context(patch.object(run, "start_probes"))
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
                {"repeat": 1, "condition": condition, "status": status},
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


if __name__ == "__main__":
    unittest.main()
