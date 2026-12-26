"""Synthetic tests for P1-03; no real host inventory or external commands."""

from __future__ import annotations

import argparse
import ast
import copy
import importlib.util
import json
import os
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location(
    "experiment_host_audit", ROOT / "scripts/lib/experiment_host_audit.py")
audit = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(audit)

IMAGE = "sha256:" + "a" * 64
OTHER_IMAGE = "sha256:" + "b" * 64
COMMIT = "1" * 40
OTHER_COMMIT = "2" * 40


class HostAuditTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        base = Path(self.tmp.name)
        self.repo = base / "repo"
        self.system = base / "system"
        self.repo.mkdir()
        self.system.mkdir()
        (self.repo / "benchmarks/load").mkdir(parents=True)
        shutil.copyfile(ROOT / "benchmarks/load/common.py",
                        self.repo / "benchmarks/load/common.py")
        self.guard = mock.patch.object(
            audit.subprocess, "run",
            side_effect=AssertionError("real subprocess forbidden in synthetic tests"))
        self.guard.start()
        self.addCleanup(self.guard.stop)
        self.host = audit.Host(self.repo, self.system)
        self.out = self.repo / "evidence/runs/test"
        self.commands = []
        self.git_status = ""
        self.git_commit = COMMIT

        def fake_git(args, timeout=10):
            self.commands.append(list(args))
            if args == ["git", "branch", "--show-current"]:
                return "main"
            if args[:2] == ["git", "status"]:
                return self.git_status
            if args[:2] == ["git", "ls-files"]:
                return ""
            if args[:2] == ["git", "ls-tree"]:
                return ""
            return None

        self.host.run = mock.Mock(side_effect=fake_git)
        self.host.common.git_snapshot = mock.Mock(
            side_effect=lambda *a, **k: {"commit": self.git_commit})
        self.write_history()
        self.current = self.snapshot()

    def write(self, path: Path, content):
        path.parent.mkdir(parents=True, exist_ok=True)
        if not isinstance(content, str):
            content = json.dumps(content)
        path.write_text(content, encoding="utf-8")

    def syswrite(self, path: str, content: str):
        self.write(self.system / path.lstrip("/"), content)

    def write_history(self):
        for campaign in audit.CAMPAIGNS:
            base = self.repo / audit.HISTORICAL / "meta/campaigns" / campaign
            commit = COMMIT if campaign == "full_integral" else OTHER_COMMIT
            self.write(base / "protocol_frozen.json", {
                "host_commit": commit, "image_id": IMAGE,
                "thermal_gate": {"tctl_c_max": 65.0, "load1_max": 1.0,
                                 "cpu_pct_prior_max": 10.0},
                "script_sha256": {},
            })
            self.write(base / "preflight_snapshot.json", {
                "host_commit": commit, "image_id": IMAGE,
                "platform": "Linux-6.17.0-test-x86_64-with-glibc2.39",
                "python": "3.12.3", "docker": "29.9.3",
                "cpu_freq": {"governor": "powersave"},
                "ac_power": True, "loadavg_1m": 0.92,
            })
            self.write(base / "preflight_article.txt",
                       "Host:       synthetic-ThinkPad-P14s-Gen-5-AMD\n"
                       "  [OK]   CPU governor: powersave\n"
                       "  [OK]   Turbo/boost state: cpufreq_boost=1\n"
                       "  [OK]   OS: Ubuntu 24.04.5 LTS\n"
                       "  [OK]   Kernel: 6.17.0-test\n"
                       "  [OK]   Logical CPUs: 16\n")
            self.write(base / "agent_sha.txt", commit + "\n")
            self.write(base / "image_id.txt", IMAGE + "\n")
        self.write(self.repo / audit.HISTORICAL / "coldstart/unified_coldstart_manifest.json", {
            "git": {"commit": COMMIT},
            "cpu_model": "Synthetic AMD CPU",
            "packages": {"httpx": "0.28.1", "psutil": "7.2.2"},
            "meminfo_total": "MemTotal: 8388608 kB",
        })

    def snapshot(self):
        return {
            "hardware": {
                "model": "ThinkPad P14s Gen 5 AMD", "cpu_model": "Synthetic AMD CPU",
                "architecture": "x86_64", "logical_cpus": 16, "memory_total_mb": 8192.0,
                "campaign_filesystem": {"free_gib": 100.0},
                "repository_filesystem": {"free_gib": 100.0},
            },
            "os": {
                "distribution": "Ubuntu 24.04.5 LTS", "version": "24.04.5",
                "kernel": "6.17.0-test", "architecture": "x86_64",
                "ac_power": True, "laptop": True, "desktop": False,
                "clock_synchronized": True, "power_profile": "balanced",
            },
            "cpu": {"governors": ["powersave"], "boost": "cpufreq_boost=1"},
            "python": {"available": True, "version": "3.12.3",
                       "packages": {"httpx": "0.28.1", "psutil": "7.2.2"}},
            "docker": {
                "available": True, "server_version": "29.9.3",
                "image_tag": "sas-agent:article", "image_status": "present",
                "image_id": IMAGE, "containers": [], "storage": {"free_gib": 100.0},
            },
            "git": {
                "available": True, "commit": COMMIT, "branch": "main",
                "staged": [], "unstaged": [], "tracked_changes": [],
                "untracked_count": 0, "other_untracked_count": 0,
                "known_complementary_untracked": [], "production_sha256": {},
            },
            "interference": self.sample(),
            "certificates": {"required_files_present": {"ca.cert": True}},
            "observed": {"load_1m": 0.2},
        }

    def sample(self, temperature=50.0):
        return {
            "timestamp_utc": "2026-01-01T00:00:00Z",
            "temperature": {"value_c": temperature, "sensor": "k10temp:Tctl",
                            "fallback": False, "identified_tctl": True},
            "load_1m": 0.2, "load_5m": 0.2, "load_15m": 0.2,
            "cpu_busy_pct": 2.0,
            "memory": {"available_mb": 8192.0, "swap_used_mb": 0.0},
            "activity": {"swap_active": False, "swap_in_pages": 0, "swap_out_pages": 0},
            "processes": {"available": True, "categorized": [], "high_consumption": []},
            "ports": {"checked": [19717], "available": True, "conflicts": []},
            "update_services": {}, "package_locks": [],
        }

    def ready(self):
        frozen = audit.frozen_integrity(self.host, self.out, self.current)
        return audit.evaluate(self.current, frozen, dict(audit.LIMITS))

    def check(self, name):
        return next(c for c in self.ready()["checks"] if c["criterion"] == name)

    def row(self, field, campaign="full_integral"):
        baseline = audit.load_historical(self.host)
        result = audit.compare(self.host, baseline, self.current)
        return next(r for r in result["rows"]
                    if r["field"] == field and r["campaign"] == campaign)

    def freeze(self, image=IMAGE):
        path = self.out / "meta/protocol_frozen.json"
        self.write(path, {"host_commit": COMMIT, "image_id": image,
                          "image_tag": "sas-agent:article", "script_sha256": {}})
        return path

    def args(self, mode="host_ready", wait=False):
        return argparse.Namespace(
            mode=mode, out_root=self.out, image="sas-agent:article",
            python="synthetic-python", certs_dir=None,
            target="readiness_polling_sensitivity", port=None, wait=wait,
            timeout=10.0, interval=5.0, frozen_protocol=None,
            require_frozen=False, image_optional=False)

    def run_synthetic(self, mode="host_ready", wait=False):
        with mock.patch.object(audit, "collect", side_effect=lambda *a, **k: copy.deepcopy(self.current)):
            return audit.run_audit(self.host, self.args(mode, wait))

    def test_01_read_historical_references(self):
        baseline = audit.load_historical(self.host)
        fields = baseline["campaigns"]["full_integral"]["fields"]
        self.assertEqual(fields["os.kernel"]["value"], "6.17.0-test")
        self.assertEqual(fields["cpu.governors"]["value"], ["powersave"])
        self.assertEqual(fields["docker.image_id"]["value"], IMAGE)
        self.assertEqual(fields["python.packages.httpx"]["value"], "0.28.1")
        self.assertIn("protocol_frozen.json", fields["docker.image_id"]["source"])
        self.assertTrue(all(baseline["sources_sha256"].values()))
        self.assertNotIn("synthetic-ThinkPad", json.dumps(baseline))

    def test_02_preserve_differences_between_historical_campaigns(self):
        baseline = audit.load_historical(self.host)
        diffs = {d["field"]: d for d in baseline["differences_between_campaigns"]}
        self.assertEqual(diffs["git.commit"]["full_integral"]["value"], COMMIT)
        self.assertEqual(diffs["git.commit"]["complementary"]["value"], OTHER_COMMIT)
        self.assertEqual(self.row("python.packages.httpx", "complementary")["state"],
                         "unavailable_historical")

    def test_03_equivalent_configuration(self):
        for field in ("hardware.model", "os.kernel", "cpu.governors", "cpu.boost",
                      "docker.image_id", "git.commit", "python.version"):
            with self.subTest(field=field):
                self.assertEqual(self.row(field)["state"], "match")
        self.assertTrue(self.ready()["admitted"])

    def test_04_different_kernel_is_nonblocking(self):
        self.current["os"]["kernel"] = "7.0.0-test"
        row = self.row("os.kernel")
        self.assertEqual((row["state"], row["severity"]), ("different", "warning"))
        self.assertTrue(self.ready()["admitted"])

    def test_05_different_governor(self):
        self.current["cpu"]["governors"] = ["performance"]
        row = self.row("cpu.governors")
        self.assertEqual(row["state"], "different")
        self.assertIn("governor", row["recommendation"])
        self.assertTrue(self.ready()["admitted"])

    def test_06_different_boost(self):
        self.current["cpu"]["boost"] = "cpufreq_boost=0"
        self.assertEqual(self.row("cpu.boost")["state"], "different")

    def test_07_ac_disconnected(self):
        self.syswrite("/sys/class/power_supply/AC/type", "Mains")
        self.syswrite("/sys/class/power_supply/AC/online", "0")
        self.syswrite("/sys/class/power_supply/BAT0/type", "Battery")
        power = audit.power_inventory(self.host)
        self.assertFalse(power["ac_power"])
        self.current["os"].update(power)
        self.assertIn("ac_power", self.ready()["blocking"])

    def test_08_temperature_above_limit(self):
        self.current["interference"]["temperature"]["value_c"] = 65.1
        self.assertIn("temperature_tctl_c", self.ready()["blocking"])
        self.current["interference"]["temperature"]["value_c"] = 65.0
        self.assertEqual(self.check("temperature_tctl_c")["status"], "pass")

    def test_09_load_above_limit(self):
        self.current["interference"]["load_1m"] = 1.01
        self.assertIn("load_1m", self.ready()["blocking"])

    def test_10_cpu_above_limit(self):
        self.current["interference"]["cpu_busy_pct"] = 10.1
        self.assertIn("cpu_busy_pct", self.ready()["blocking"])

    def test_11_temperature_sensor_unavailable_or_fallback(self):
        for load in ({}, {"temperatures_c": {"nvme:Composite": 40.0},
                          "temperature_max_c": 40.0}):
            with self.subTest(load=load):
                temp = audit.temperature(self.host, load)
                self.current["interference"]["temperature"] = temp
                self.assertEqual(self.check("temperature_tctl_c")["status"], "unavailable")
                self.assertIn("temperature_tctl_c", self.ready()["blocking"])
        self.assertTrue(temp["fallback"])
        self.syswrite("/sys/class/hwmon/hwmon0/name", "k10temp")
        self.syswrite("/sys/class/hwmon/hwmon0/temp1_label", "Tctl")
        self.syswrite("/sys/class/hwmon/hwmon0/temp1_input", "51000")
        temp = audit.temperature(self.host, {})
        self.assertTrue(temp["identified_tctl"])
        self.assertTrue(temp["fallback"])
        self.assertEqual(temp["value_c"], 51.0)

    def test_12_insufficient_memory(self):
        self.current["interference"]["memory"]["available_mb"] = 4095
        self.assertIn("available_memory_mb", self.ready()["blocking"])

    def test_13_insufficient_disk(self):
        self.current["hardware"]["campaign_filesystem"]["free_gib"] = 19.9
        self.assertIn("campaign_disk_gib", self.ready()["blocking"])

    def counters(self, swap_in=0, swap_out=0, timestamp=0.0):
        return {"time": timestamp, "swap": {"pswpin": swap_in, "pswpout": swap_out},
                "disks": {}, "processes": {}}

    def test_14_used_swap_without_activity(self):
        activity = audit.delta_activity(self.counters(4, 8), self.counters(4, 8, 1))
        self.current["interference"]["activity"] = activity
        self.current["interference"]["memory"]["swap_used_mb"] = 512
        self.assertFalse(activity["swap_active"])
        self.assertEqual(self.check("swap_activity")["status"], "pass")

    def test_15_swap_activity(self):
        activity = audit.delta_activity(self.counters(), self.counters(1, 2, 1))
        self.current["interference"]["activity"] = activity
        self.assertTrue(activity["swap_active"])
        self.assertIn("swap_activity", self.ready()["blocking"])

    def test_16_docker_unavailable_diagnostic_still_records(self):
        docker = audit.docker_inventory(self.host, "sas-agent:article", [19717])
        self.assertFalse(docker["available"])
        self.current["docker"] = docker
        code, directory, readiness = self.run_synthetic("host_audit")
        self.assertEqual(code, 0)
        self.assertTrue((directory / "readiness.json").is_file())
        self.assertIn("docker", readiness["blocking"])
        code, _, _ = self.run_synthetic("host_ready")
        self.assertEqual(code, 1)

    def test_17_missing_image(self):
        self.current["docker"].update(image_status="missing", image_id=None)
        self.assertIn("docker_image", self.ready()["blocking"])
        result = audit.evaluate(self.current, {"status": "not_frozen", "checks": []},
                                dict(audit.LIMITS), require_image=False)
        self.assertNotIn("docker_image", result["blocking"])

    def test_18_image_different_from_historical(self):
        self.current["docker"]["image_id"] = OTHER_IMAGE
        self.freeze(OTHER_IMAGE)
        self.assertEqual(self.row("docker.image_id")["state"], "different")
        self.assertEqual(self.check("frozen_integrity")["status"], "pass")
        self.assertTrue(self.ready()["admitted"])

    def test_19_image_differs_from_new_frozen_protocol(self):
        self.freeze(OTHER_IMAGE)
        self.assertEqual(self.row("docker.image_id")["state"], "match")
        self.assertIn("frozen_integrity", self.ready()["blocking"])

    def test_19b_frozen_script_and_missing_required_protocol(self):
        path = self.freeze()
        self.write(self.repo / "main.py", "original")
        data = json.loads(path.read_text())
        data["script_sha256"] = {"main.py": self.host.digest(self.repo / "main.py")}
        self.write(path, data)
        self.assertEqual(self.check("frozen_integrity")["status"], "pass")
        self.write(self.repo / "main.py", "changed")
        self.assertIn("frozen_integrity", self.ready()["blocking"])
        missing = audit.frozen_integrity(self.host, self.repo / "absent", self.current,
                                         required=True)
        self.assertEqual(missing["status"], "failed")

    def test_20_dependencies_unavailable(self):
        py = audit.python_inventory(self.host, str(self.repo / "missing-python"))
        self.assertFalse(py["available"])
        self.current["python"] = py
        self.assertIn("python", self.ready()["blocking"])
        self.assertIn("benchmark_dependencies", self.ready()["blocking"])
        self.assertTrue(callable(audit.load_common(self.repo).wait_thermal_gate))

    def test_21_tracked_git_changes(self):
        self.git_status = "M  main.py\0 M database.py\0R  new.py\0old.py\0"
        git = audit.git_inventory(self.host)
        self.assertEqual(git["staged"], ["main.py", "new.py"])
        self.assertEqual(git["unstaged"], ["database.py"])
        self.current["git"] = git
        self.assertIn("git_tracked", self.ready()["blocking"])

    def test_22_known_untracked_files_preserved(self):
        for name in audit.KNOWN_UNTRACKED:
            self.write(self.repo / name, "synthetic archive")
        self.git_status = "".join(f"?? {name}\0" for name in audit.KNOWN_UNTRACKED)
        git = audit.git_inventory(self.host)
        self.current["git"] = git
        self.assertEqual(git["untracked_count"], 2)
        self.assertEqual(git["tracked_changes"], [])
        self.assertEqual(git["other_untracked_count"], 0)
        self.assertTrue(self.ready()["admitted"])
        for name in audit.KNOWN_UNTRACKED:
            self.assertEqual((self.repo / name).read_text(), "synthetic archive")

    def processes(self, active=False):
        before = {999991: {"name": "firefox", "ticks": 0, "started": 1,
                           "memory_mb": 100.0, "io_bytes": 0}}
        ticks = os.sysconf("SC_CLK_TCK")
        after = copy.deepcopy(before)
        if active:
            after[999991]["ticks"] = ticks
            after[999991]["io_bytes"] = 2 * 1024 * 1024
        return audit.summarize_processes(before, after, 1.0)

    def test_23_idle_process_presence_is_not_interference(self):
        processes = self.processes(False)
        self.current["interference"]["processes"] = processes
        self.assertEqual(len(processes["categorized"]), 1)
        self.assertEqual(processes["high_consumption"], [])
        self.assertEqual(self.check("process_consumption")["status"], "pass")
        self.assertTrue(self.ready()["admitted"])

    def test_24_high_consumption_process(self):
        self.current["interference"]["processes"] = self.processes(True)
        check = self.check("process_consumption")
        self.assertEqual(check["severity"], "warning")
        self.assertIn("firefox", check["recommendation"])

    def test_25_port_conflict(self):
        self.syswrite("/proc/net/tcp",
                      "  sl  local_address rem_address   st\n"
                      f"   0: 0100007F:{19717:04X} 00000000:0000 0A\n")
        self.assertEqual(audit.listening_ports(self.host), {19717})
        self.assertEqual(audit.published_ports("0.0.0.0:19717->9000/tcp"), [19717])
        self.current["interference"]["ports"]["conflicts"] = [19717]
        self.assertIn("ports", self.ready()["blocking"])

    def wait_with(self, temperatures):
        clock = [0.0]
        values = iter(temperatures)

        def load(host, snapshot_fn=None):
            clock[0] += 0.1
            sample = self.sample(next(values))
            sample["_raw"] = {}
            return sample

        fake_time = SimpleNamespace(
            perf_counter=lambda: clock[0],
            monotonic=lambda: clock[0],
            sleep=lambda seconds: clock.__setitem__(0, clock[0] + seconds),
        )
        original = self.host.common.host_load_snapshot
        with mock.patch.object(audit, "time", fake_time), \
                mock.patch.object(audit, "load_sample", side_effect=load):
            result = audit.stability(self.host, dict(audit.LIMITS), wait=True,
                                     timeout=10.0, interval=5.0)
        self.assertIs(self.host.common.host_load_snapshot, original)
        return result

    def test_26_stability_timeout(self):
        result = self.wait_with([80.0, 79.0, 78.0, 77.0])
        self.assertFalse(result["passed"])
        self.assertTrue(result["timed_out"])
        self.assertGreaterEqual(result["checks"], 2)
        self.assertIn("temperature:above_limit", result["reasons"])

    def test_27_stability_after_waiting(self):
        result = self.wait_with([80.0, 50.0])
        self.assertTrue(result["passed"])
        self.assertFalse(result["timed_out"])
        self.assertEqual(result["checks"], 2)
        self.assertEqual([s["temperature_c"] for s in result["samples"]], [80.0, 50.0])

    def test_27b_waiting_does_not_approve_missing_sensor(self):
        result = self.wait_with([None, None, None, None])
        self.assertFalse(result["passed"])
        self.assertIn("temperature:unavailable", result["reasons"])

    def test_28_separate_readiness_and_comparability(self):
        self.current["os"]["kernel"] = "7.0.0-test"
        self.current["docker"]["server_version"] = "30.0.0"
        self.current["python"]["version"] = "3.12.4"
        code, _, readiness = self.run_synthetic()
        self.assertEqual(code, 0)
        self.assertEqual(readiness["status"], "ready")
        self.assertEqual(readiness["comparability"]["status"], "differences_documented")
        self.assertEqual(readiness["frozen_protocol"]["status"], "not_frozen")

    def test_29_missing_historical_values(self):
        row = self.row("hardware.bios_version")
        self.assertIsNone(row["historical"])
        self.assertEqual(row["state"], "unavailable_historical")
        self.assertEqual(self.row("observed.load_1m")["state"], "incomparable")

    def test_30_successive_audits_never_overwrite(self):
        _, first, _ = self.run_synthetic("host_audit")
        before = {p.name: p.read_bytes() for p in first.iterdir()}
        _, second, _ = self.run_synthetic("host_audit")
        self.assertNotEqual(first, second)
        self.assertEqual(before, {p.name: p.read_bytes() for p in first.iterdir()})
        self.assertTrue({
            "host_snapshot.json", "historical_baseline.json", "environment_comparison.csv",
            "readiness.json", "stability_samples.csv", "preparation_recommendations.txt",
            "artifacts_sha256.json",
        }.issubset(before))
        with self.assertRaises(ValueError):
            audit.validate_output(self.host, self.repo / audit.HISTORICAL)

    def test_31_no_secret_collection(self):
        secret = "SYNTHETIC_SECRET_TOKEN"
        self.syswrite("/proc/123/comm", "firefox")
        fields = ["S"] + ["0"] * 30
        self.syswrite("/proc/123/stat", "123 (firefox) " + " ".join(fields))
        self.syswrite("/proc/123/cmdline", secret)
        self.syswrite("/proc/123/environ", secret)
        self.syswrite("/proc/123/status", "VmRSS:\t1024 kB\n")
        self.syswrite("/sys/class/dmi/id/product_serial", secret)
        processes = audit.process_sample(self.host)
        self.assertNotIn(secret, json.dumps(processes))

        calls = []

        def docker(args, timeout=10):
            calls.append(args)
            if args == ["docker", "context", "show"]:
                return "default"
            if args[:2] == ["docker", "version"]:
                return json.dumps({"client": "29", "server": "29"})
            if args[:2] == ["docker", "info"]:
                return json.dumps({"security": [], "root_dir": "/var/lib/docker"})
            if args[:2] == ["docker", "context"]:
                return "unix:///var/run/docker.sock"
            if args[:3] == ["docker", "image", "inspect"]:
                return json.dumps({"id": IMAGE, "digests": []})
            if args[:2] == ["docker", "ps"]:
                return ""
            return None

        self.host.run = mock.Mock(side_effect=docker)
        with mock.patch.dict(os.environ, {"DOCKER_HOST": "", "DOCKER_CONTEXT": "",
                                         "SYNTHETIC_TOKEN": secret}):
            result = audit.docker_inventory(self.host, "sas-agent:article", [19717])
        self.assertEqual(result["image_id"], IMAGE)
        self.assertNotIn(secret, json.dumps(result))
        for args in calls:
            self.assertTrue(audit.Host.allowed(args), args)
            self.assertNotIn(".Config.Env", " ".join(args))

    def test_32_no_destructive_operations(self):
        forbidden = [
            ["sudo", "true"], ["docker", "run", "image"], ["docker", "pull", "image"],
            ["docker", "build", "."], ["docker", "system", "prune"],
            ["docker", "rm", "container"], ["systemctl", "stop", "snapd"],
            ["git", "clean", "-fd"], ["git", "branch", "-D", "x"],
            ["powerprofilesctl", "set", "performance"], ["pip", "install", "x"],
        ]
        for command in forbidden:
            with self.subTest(command=command):
                self.assertFalse(audit.Host.allowed(command))
                with self.assertRaises(ValueError):
                    audit.Host.run(self.host, command)
        tree = ast.parse((ROOT / "scripts/lib/experiment_host_audit.py").read_text())
        calls = {
            node.func.attr for node in ast.walk(tree)
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
        }
        self.assertFalse(calls & {"unlink", "rmdir", "rmtree", "kill", "killpg",
                                  "terminate", "system", "write_text", "write_bytes"})

    def test_33_historical_evaluation_flow_preserved(self):
        evaluate = (ROOT / "scripts/evaluate.sh").read_text()
        runner = (ROOT / "scripts/lib/run_campaign.sh").read_text()
        all_flow = runner.split("stage_all() {", 1)[1].split("\n}", 1)[0]
        self.assertNotIn("host_audit", all_flow)
        self.assertNotIn("host_ready", all_flow)
        self.assertIn("host-preflight)", evaluate)
        self.assertIn("host_audit|host_ready)", evaluate)
        preflight = runner.split("stage_preflight() {", 1)[1].split("\nstage_freeze()", 1)[0]
        self.assertIn("REQUIRE_AC_POWER=0 REQUIRE_CLEAN_GIT=0 MAX_LOAD_1M=1.0", preflight)
        self.assertIn("WARN preflight_host non-zero", preflight)
        self.assertLess(runner.index("host_audit|host_ready)"),
                        runner.index('die "set CERTS_DIR'))

    def test_34_production_equivalence_uses_hashes(self):
        self.write(self.repo / "main.py", "production")
        baseline = audit.load_historical(self.host)
        blob = audit.git_blob_hash(self.repo / "main.py")
        baseline["campaigns"]["full_integral"]["production_tree"] = {"main.py": blob}
        self.current["git"]["production_sha256"] = {
            "main.py": self.host.digest(self.repo / "main.py")}
        self.current["docker"]["image_id"] = OTHER_IMAGE
        result = audit.compare(self.host, baseline, self.current)
        eq = result["production_equivalence"]["full_integral"]
        self.assertTrue(eq["production_source_equivalent"])
        self.assertEqual(eq["image_content_assessment"],
                         "not_verified_without_starting_container")
        self.write(self.repo / "main.py", "modified")
        result = audit.compare(self.host, baseline, self.current)
        self.assertFalse(result["production_equivalence"]["full_integral"]
                         ["production_source_equivalent"])

    def test_35_partial_inventory_collection(self):
        self.host.common.host_load_snapshot = mock.Mock(return_value={})
        self.host.common.cpu_freq_snapshot = mock.Mock(return_value={})
        self.host.common.thermal_throttling_hints = mock.Mock(return_value={})
        with mock.patch.object(audit.time, "sleep"), \
                mock.patch.object(audit.platform, "machine", return_value="x86_64"), \
                mock.patch.object(audit.platform, "release", return_value="synthetic"), \
                mock.patch.object(audit.shutil, "disk_usage",
                                  return_value=SimpleNamespace(total=100 << 30, free=50 << 30)):
            result = audit.collect(
                self.host, out_root=self.out, image="sas-agent:article",
                interpreter=str(self.repo / "missing-python"), ports=[19717], certs=None)
        self.assertFalse(result["python"]["available"])
        self.assertFalse(result["docker"]["available"])
        readiness = audit.evaluate(result, {"status": "not_frozen", "checks": []},
                                   dict(audit.LIMITS))
        self.assertFalse(readiness["admitted"])
        self.assertIn("certificates", readiness["warnings"])


if __name__ == "__main__":
    unittest.main()
