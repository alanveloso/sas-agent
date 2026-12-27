"""Synthetic tests for host auditing; no real host inventory or external commands."""

from __future__ import annotations

import argparse
import ast
import builtins
import copy
import csv
import hashlib
import importlib.util
import inspect
import io
import json
import os
import re
import shutil
import stat
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path
from types import MethodType, SimpleNamespace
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
            base = (self.repo / audit.HISTORICAL / "meta/campaigns"
                    / audit.history_compat.PUBLISHED_CAMPAIGN_DIRS[campaign])
            commit = COMMIT if campaign == "historical_baseline_20261112" else OTHER_COMMIT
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
            self.write(base / audit.history_compat.HISTORICAL_PREFLIGHT_FILE,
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
                "daemon_local": True, "mode": "rootful",
                "locality": {"status": "local",
                             "evidence_level": "transport_and_daemon_metadata",
                             "transport": "unix", "reasons": []},
                "image_tag": "sas-agent:evaluation", "image_status": "present",
                "image_id": IMAGE, "containers": [], "storage": {"free_gib": 100.0},
            },
            "git": {
                "available": True, "commit": COMMIT, "branch": "main",
                "staged": [], "unstaged": [], "tracked_changes": [],
                "untracked_count": 0, "other_untracked_count": 0,
                "known_historical_archives_untracked": [], "production_sha256": {},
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

    def row(self, field, campaign="historical_baseline_20261112"):
        baseline = audit.load_historical(self.host)
        result = audit.compare(self.host, baseline, self.current)
        return next(r for r in result["rows"]
                    if r["field"] == field and r["campaign"] == campaign)

    def freeze(self, image=IMAGE):
        path = self.out / "meta/protocol_frozen.json"
        self.write(path, {"host_commit": COMMIT, "image_id": image,
                          "image_tag": "sas-agent:evaluation", "script_sha256": {}})
        return path

    def args(self, mode="host_ready", wait=False):
        return argparse.Namespace(
            mode=mode, out_root=self.out, image="sas-agent:evaluation",
            python="synthetic-python", certs_dir=None,
            target="readiness_polling_sensitivity", port=None, wait=wait,
            timeout=10.0, interval=5.0, frozen_protocol=None,
            require_frozen=False, image_optional=False)

    def run_synthetic(self, mode="host_ready", wait=False):
        with mock.patch.object(audit, "collect", side_effect=lambda *a, **k: copy.deepcopy(self.current)):
            return audit.run_audit(self.host, self.args(mode, wait))

    def test_01_read_historical_references(self):
        baseline = audit.load_historical(self.host)
        fields = baseline["campaigns"]["historical_baseline_20261112"]["fields"]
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
        self.assertEqual(diffs["git.commit"]["historical_baseline_20261112"]["value"], COMMIT)
        self.assertEqual(diffs["git.commit"]["historical_baseline_20261113"]["value"], OTHER_COMMIT)
        self.assertEqual(self.row("python.packages.httpx", "historical_baseline_20261113")["state"],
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
        docker = audit.docker_inventory(self.host, "sas-agent:evaluation", [19717])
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
        with mock.patch.object(time, "sleep",
                               side_effect=AssertionError("real sleep forbidden")), \
                mock.patch.object(audit, "load_sample", side_effect=load):
            result = audit.stability(self.host, dict(audit.LIMITS), wait=True,
                                     timeout=10.0, interval=5.0,
                                     monotonic=fake_time.perf_counter,
                                     sleep=fake_time.sleep)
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
            result = audit.docker_inventory(self.host, "sas-agent:evaluation", [19717])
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
            # platform.system() identifies the OS; os.system() executes commands.
            and not (node.func.attr == "system" and isinstance(node.func.value, ast.Name)
                     and node.func.value.id == "platform")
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
        baseline["campaigns"]["historical_baseline_20261112"]["production_tree"] = {"main.py": blob}
        self.current["git"]["production_sha256"] = {
            "main.py": self.host.digest(self.repo / "main.py")}
        self.current["docker"]["image_id"] = OTHER_IMAGE
        result = audit.compare(self.host, baseline, self.current)
        eq = result["production_equivalence"]["historical_baseline_20261112"]
        self.assertTrue(eq["production_source_equivalent"])
        self.assertEqual(eq["image_content_assessment"],
                         "not_verified_without_starting_container")
        self.write(self.repo / "main.py", "modified")
        result = audit.compare(self.host, baseline, self.current)
        self.assertFalse(result["production_equivalence"]["historical_baseline_20261112"]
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
                self.host, out_root=self.out, image="sas-agent:evaluation",
                interpreter=str(self.repo / "missing-python"), ports=[19717], certs=None)
        self.assertFalse(result["python"]["available"])
        self.assertFalse(result["docker"]["available"])
        readiness = audit.evaluate(result, {"status": "not_frozen", "checks": []},
                                   dict(audit.LIMITS))
        self.assertFalse(readiness["admitted"])
        self.assertIn("certificates", readiness["warnings"])

    # Host audit: synthetic frozen plans, Docker locality, clock and certificates.
    def prepare_review_fixture(self):
        for rel in ("benchmarks/load/integrated_band_profile_plan.py",
                    "benchmarks/load/provisioning_validation.py",
                    "domain/band_profile.py"):
            destination = self.repo / rel
            destination.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(ROOT / rel, destination)
        for campaign, scripts in audit.PLAN_SCRIPTS.items():
            for name in scripts:
                rel = (f"benchmarks/load/{name}" if campaign == "integrated_band_profile"
                       else name)
                path = self.repo / rel
                if not path.exists():
                    self.write(path, "# synthetic script\n")
        self.certs = Path(self.tmp.name) / "certs"
        for name in audit.ALL_CERTS:
            self.write(self.certs / name,
                       "SYNTHETIC_PRIVATE_KEY_CONTENT" if name.endswith(".key")
                       else "synthetic public certificate " + name)
        self.current["certificates"] = audit.certificate_inventory(self.certs)
        self.current["certificates"]["temporary_pki_fixture_available"] = True
        self.current["python"]["packages"]["cryptography"] = "synthetic"
        self.domain = audit.extract_source(self.repo / "domain/band_profile.py")

    @staticmethod
    def canonical(value):
        return hashlib.sha256(json.dumps(
            value, sort_keys=True, separators=(",", ":"), ensure_ascii=False
        ).encode("utf-8")).hexdigest()

    def file_hash(self, path):
        return hashlib.sha256(Path(path).read_bytes()).hexdigest()

    def make_review_plan(self, campaign="integrated_band_profile"):
        if not hasattr(self, "certs"):
            self.prepare_review_fixture()
        protocol_path = self.out / "meta/protocol_frozen.json"
        if not protocol_path.exists():
            self.freeze()
            protocol = json.loads(protocol_path.read_text())
            protocol.update(smoke=0, seed=42, out_root=str(self.out.resolve()),
                            certs_dir=str(self.certs.resolve()))
            self.write(protocol_path, protocol)
        scripts = {}
        for name in audit.PLAN_SCRIPTS[campaign]:
            rel = (f"benchmarks/load/{name}" if campaign == "integrated_band_profile"
                   else name)
            scripts[name] = self.file_hash(self.repo / rel)

        if campaign == "integrated_band_profile":
            profiles, refs = {}, {}
            for index, key in enumerate(("A", "B", "C", "C_replacement")):
                rel = f"benchmarks/integrated_profiles/synth_{key}.json"
                data = {
                    "profile_id": f"synth_{key}",
                    "band_low_hz": 3550000000 + index * 20000000,
                    "band_high_hz": 3570000000 + index * 20000000,
                    "channel_width_hz": 10000000,
                    "regulatory_rule_id": "SYNTH_TEST",
                }
                path = self.repo / rel
                self.write(path, data)
                normalized = self.domain.profile_from_mapping(data).to_mapping()
                refs[key] = rel
                profiles[key] = {
                    "profile_id": data["profile_id"], "source": str(path.resolve()),
                    "source_sha256": self.file_hash(path),
                    "normalized_sha256": self.canonical(normalized),
                    "synthetic": True, "delivery": "BAND_PROFILE_FILE",
                    "configuration": data, "normalized_configuration": normalized,
                }
            config = {
                "seed": 42, "repeats": 1, "conditions": ["selective", "joint"],
                "order": "fixed", "image": "sas-agent:evaluation", "base_port": 21000,
                "populations": {"A": 10, "B": 6, "C": 4},
                "profiles": refs, "profile_delivery": "file",
            }
            plan = {
                "experiment_id": campaign, "configuration": config, "profiles": profiles,
                "vectors": [], "phases": ["provisioning"], "attribution": {},
                "metric_definitions": {}, "resume_policy": "synthetic",
                "schedule": [
                    {"repeat": 1, "order_in_block": 1, "condition": "selective", "seed": 1042},
                    {"repeat": 1, "order_in_block": 2, "condition": "joint", "seed": 1042},
                ],
            }
            frozen = {"plan_sha256": self.canonical(plan), "plan": plan, "scripts": scripts}
        else:
            plan = {field: {} for field in audit.PLAN_FIELDS[campaign]}
            plan["schedule"] = [{"repeat": 1}]
            if campaign == "provisioning_validation":
                calibration = {}
                for key, rel in (
                    ("runs", "evidence/experiments/calibration/runs.csv"),
                    ("selection", "evidence/experiments/analysis/selection.json"),
                ):
                    self.write(self.repo / rel, "synthetic " + key)
                    calibration[key] = rel
                    calibration[key + "_sha256"] = self.file_hash(self.repo / rel)
                manifest = self.repo / "evidence/experiments/calibration/container_concurrency_manifest.json"
                self.write(manifest, {})
                calibration["manifest_sha256"] = self.file_hash(manifest)
                population = self.canonical(["synthetic population"])
                plan.update({
                    "campaign_id": campaign, "expected_image_id": IMAGE,
                    "base_seed": 204242, "repeats": 1, "planned_deployments": 1,
                    "population_sha256_by_block": {"1": population},
                    "schedule": [{"repeat": 1, "population_sha256": population}],
                    "calibration": calibration, "script_sha256": scripts,
                })
            elif campaign == "persistent_mtls_revocation":
                plan.update({
                    "experiment": campaign, "commit": COMMIT, "expected_image_id": IMAGE,
                    "repetitions": 1, "scenarios": ["A"], "pal_wait_sec": 10,
                    "schedule": [{"key": "A001", "scenario": "A", "repetition": 1}],
                    "script_sha256": scripts,
                })
            else:
                profiles = {}
                protocol = json.loads(protocol_path.read_text())
                for name in ("cbrs_winnforum", "br_anatel_privativa"):
                    rel = f"benchmarks/profiles/{name}.json"
                    self.write(self.repo / rel, {"profile_id": name})
                    profiles[name] = self.file_hash(self.repo / rel)
                    protocol["script_sha256"][rel] = profiles[name]
                protocol["script_sha256"].update(scripts)
                self.write(protocol_path, protocol)
                plan.update({
                    "experiment": campaign, "seed": 304242, "warmup": 0,
                    "profile_sha256": profiles, "scripts": scripts,
                    "commit": COMMIT, "image_id": IMAGE, "image_tag": "sas-agent:evaluation",
                    "protocol_sha256": self.file_hash(protocol_path),
                    "cert_sha256": {name: self.file_hash(self.certs / name)
                                    for name in audit.PUBLIC_CERTS},
                })
            frozen = {**plan, "created_utc": "2026-01-01T00:00:00Z",
                      "plan_sha256": self.canonical(plan)}
        path = self.out / audit.PLAN_PATHS[campaign]
        self.write(path, frozen)
        return path

    def review_integrity(self, target="integrated_band_profile", required=False):
        return audit.frozen_integrity(
            self.host, self.out, self.current, target=target,
            require_target_plan=required, certs=getattr(self, "certs", None))

    def assert_frozen(self, expected="verified", target="integrated_band_profile",
                      required=False):
        result = self.review_integrity(target, required)
        failures = [c for c in result["checks"] if not c["passed"]]
        self.assertEqual(result["status"], expected, failures)
        return result

    def mutate_plan(self, path, mutation):
        data = json.loads(path.read_text())
        body = data["plan"] if isinstance(data.get("plan"), dict) else data
        mutation(body)
        self.write(path, data)

    def review_run(self, target="integrated_band_profile", mode="host_ready",
                   required=True, wait=False):
        args = self.args(mode, wait)
        args.target = target
        args.require_target_plan = required
        args.certs_dir = getattr(self, "certs", None)
        with mock.patch.object(audit, "collect",
                               side_effect=lambda *a, **k: copy.deepcopy(self.current)):
            return audit.run_audit(self.host, args)

    def test_36_integrated_band_profile_actual_frozen_path(self):
        path = self.make_review_plan()
        self.assertEqual(path, self.out / "meta/integrated_band_profile_frozen.json")
        result = self.assert_frozen()
        self.assertEqual(result["records"][str(path)]["kind"], "integrated_band_profile")
        self.assertFalse((self.out / "14_integrated_band_profile/plan.json").exists())

    def test_37_nested_plan_structure(self):
        path = self.make_review_plan()
        self.assert_frozen()
        data = json.loads(path.read_text())
        data["plan"] = "invalid"
        self.write(path, data)
        self.assert_frozen("failed")

    def test_38_canonical_hash_ignores_json_formatting(self):
        path = self.make_review_plan()
        data = json.loads(path.read_text())
        path.write_text(json.dumps(data, sort_keys=True, separators=(",", ":")),
                        encoding="utf-8")
        result = self.assert_frozen()
        hashes = [c for c in result["checks"] if c["field"] == "plan_sha256"]
        self.assertEqual(len(hashes), 1)
        self.assertEqual(hashes[0]["current"], self.canonical(data["plan"]))

    def test_39_changed_content_without_hash_update(self):
        path = self.make_review_plan()
        self.mutate_plan(path, lambda p: p["vectors"].append({"vector_id": "changed"}))
        before = path.read_bytes()
        result = self.assert_frozen("failed")
        self.assertTrue(any(c["field"] == "plan_sha256" and not c["passed"]
                            for c in result["checks"]))
        self.assertEqual(path.read_bytes(), before)

    def test_40_changed_synthetic_profile(self):
        path = self.make_review_plan()
        data = json.loads(path.read_text())
        for key in ("A", "B", "C", "C_replacement"):
            profile = Path(data["plan"]["profiles"][key]["source"])
            original = profile.read_text()
            with self.subTest(profile=key):
                profile.write_text(original + "\n", encoding="utf-8")
                result = self.assert_frozen("failed")
                self.assertTrue(any(c["field"] == f"profiles.{key}.source_sha256"
                                    and not c["passed"] for c in result["checks"]))
                profile.write_text(original, encoding="utf-8")
        self.assert_frozen()

    def test_41_changed_experimental_configuration(self):
        path = self.make_review_plan()
        self.mutate_plan(path, lambda p: p["configuration"]["populations"].update(A=11))
        self.assert_frozen("failed")

    def test_42_changed_schedule(self):
        path = self.make_review_plan()
        self.mutate_plan(path, lambda p: p["schedule"].reverse())
        self.assert_frozen("failed")

    def test_43_changed_seed(self):
        path = self.make_review_plan()
        self.mutate_plan(path, lambda p: p["configuration"].update(seed=43))
        self.assert_frozen("failed")

    def test_44_valid_provisioning_validation_plan(self):
        path = self.make_review_plan("provisioning_validation")
        self.assert_frozen(target="provisioning_validation", required=True)
        data = json.loads(path.read_text())
        data["created_utc"] = "2026-02-01T00:00:00Z"
        self.write(path, data)
        self.assert_frozen(target="provisioning_validation")
        data["base_seed"] += 1
        self.write(path, data)
        self.assert_frozen("failed", target="provisioning_validation")

    def test_45_valid_persistent_mtls_revocation_plan(self):
        path = self.make_review_plan("persistent_mtls_revocation")
        self.assert_frozen(target="persistent_mtls_revocation", required=True)
        self.mutate_plan(path, lambda p: p.update(repetitions=2))
        self.assert_frozen("failed", target="persistent_mtls_revocation")

    def test_46_valid_readiness_polling_sensitivity_plan(self):
        self.make_review_plan("readiness_polling_sensitivity")
        self.assert_frozen(target="readiness_polling_sensitivity", required=True)
        protocol = self.out / "meta/protocol_frozen.json"
        protocol.write_text(protocol.read_text() + "\n", encoding="utf-8")
        result = self.assert_frozen("failed", target="readiness_polling_sensitivity")
        self.assertTrue(any(c["field"] == "protocol_sha256" and not c["passed"]
                            for c in result["checks"]))

    def test_47_general_protocol_before_individual_plans(self):
        self.assertEqual(self.review_integrity()["status"], "not_frozen")
        self.freeze()
        result = audit.frozen_integrity(self.host, self.out, self.current, required=True,
                                        target="integrated_band_profile")
        self.assertEqual(result["status"], "verified")
        self.assertEqual(result["phase"], "general_protocol_frozen")

    def test_48_required_individual_plan_missing(self):
        self.freeze()
        result = self.assert_frozen("failed", required=True)
        self.assertTrue(any(c["field"] == "required_target_plan" and not c["passed"]
                            for c in result["checks"]))
        with mock.patch.dict(os.environ, {"WAIT_FOR_STABILITY": "0"}):
            args = audit.parse_args([
                "host_ready", "--out-root", str(self.out),
                "--target", "integrated_band_profile", "--require-target-plan"])
            self.assertTrue(args.require_target_plan)
            self.assertFalse(args.require_frozen)
            with mock.patch("sys.stderr"), self.assertRaises(SystemExit):
                audit.parse_args(["host_ready", "--require-target-plan"])

    def test_49_invalid_frozen_record_never_verified(self):
        self.freeze()
        path = self.out / audit.PLAN_PATHS["provisioning_validation"]
        for content in ("not json", "[]", "{}", json.dumps({
                "commit": COMMIT, "image_id": IMAGE})):
            with self.subTest(content=content):
                self.write(path, content)
                self.assert_frozen("failed", target="provisioning_validation")
        path.unlink()
        unknown = self.out / "14_integrated_band_profile/plan.json"
        self.write(unknown, {"commit": COMMIT})
        self.assert_frozen("failed")

    def test_49b_script_provenance_and_builtin_profiles(self):
        path = self.make_review_plan()
        script = self.repo / "benchmarks/load/integrated_band_profile_evidence.py"
        original = script.read_text()
        script.write_text("changed", encoding="utf-8")
        self.assert_frozen("failed")
        script.write_text(original, encoding="utf-8")

        manifest = self.out / "14_integrated_band_profile/attempt_1/manifest.json"
        data = json.loads(path.read_text())
        self.write(manifest, {"status": "running", "plan_sha256": data["plan_sha256"],
                              "image": {"id": IMAGE}, "commit": OTHER_COMMIT})
        self.assert_frozen("failed")
        manifest.unlink()

        plan = data["plan"]
        plan["configuration"]["profile_delivery"] = "builtin"
        for key, name in (("A", "cbrs_winnforum"), ("B", "br_anatel_privativa")):
            normalized = getattr(self.domain, name + "_profile")().to_mapping()
            plan["configuration"]["profiles"][key] = name
            plan["profiles"][key] = {
                "profile_id": name, "source": name, "source_sha256": None,
                "normalized_sha256": self.canonical(normalized), "synthetic": False,
                "delivery": "BAND_PROFILE", "configuration": normalized,
                "normalized_configuration": normalized,
            }
        data["plan_sha256"] = self.canonical(plan)
        self.write(path, data)
        self.assert_frozen()

    def docker_case(self, endpoint="unix:///var/run/docker.sock", *, context="default",
                    env=None, rootless=False, available=True, changes=None,
                    contexts=None, socket_present=True):
        contexts = dict(contexts or {context: endpoint})
        info = {
            "server_version": "29.9.3", "security": ["name=rootless"] if rootless else [],
            "root_dir": "/synthetic/docker", "kernel_version": "6.17.0-test",
            "os_type": "linux", "operating_system": "Ubuntu",
            "architecture": "x86_64", "name": "synthetic-host",
        }
        info.update(changes or {})
        socket_paths = {"/var/run/docker.sock", "/run/user/1000/docker.sock"}
        for name in socket_paths:
            path = self.host.p(name)
            if socket_present:
                self.write(path, "")
            elif path.exists():
                path.unlink()

        def run(args, timeout=10):
            self.assertTrue(audit.Host.allowed(args), args)
            if args == ["docker", "context", "show"]:
                return context
            if args[:2] == ["docker", "version"]:
                return json.dumps({"client": "29", "server": "29" if available else None})
            if args[:2] == ["docker", "info"]:
                return json.dumps(info) if available else None
            if args[:2] == ["docker", "context"]:
                return contexts.get(args[-1])
            if args[:3] == ["docker", "image", "inspect"]:
                return json.dumps({"id": IMAGE, "digests": []})
            if args[:2] == ["docker", "ps"]:
                return ""
            return None

        self.host.run = mock.Mock(side_effect=run)
        environment = {"DOCKER_HOST": "", "DOCKER_CONTEXT": ""}
        environment.update(env or {})
        fake_stat = SimpleNamespace(S_ISSOCK=lambda mode: True, S_ISREG=stat.S_ISREG)
        with mock.patch.dict(os.environ, environment), \
                mock.patch.object(audit, "stat", fake_stat), \
                mock.patch.object(audit.platform, "release", return_value="6.17.0-test"), \
                mock.patch.object(audit.platform, "machine", return_value="x86_64"), \
                mock.patch.object(audit.platform, "node", return_value="synthetic-host"), \
                mock.patch.object(audit.platform, "system", return_value="Linux"):
            docker = audit.docker_inventory(self.host, "sas-agent:evaluation", [19717])
        self.current["docker"] = docker
        return docker

    def test_50_local_rootful_docker(self):
        docker = self.docker_case()
        self.assertEqual(docker["mode"], "rootful")
        self.assertIs(docker["daemon_local"], True)
        self.assertEqual(docker["locality"]["evidence_level"], "transport_and_daemon_metadata")
        self.assertEqual(self.check("docker_locality")["status"], "pass")

    def test_51_local_rootless_docker(self):
        endpoint = "unix:///run/user/1000/docker.sock"
        docker = self.docker_case(endpoint, context="rootless", rootless=True,
                                  env={"DOCKER_HOST": endpoint})
        self.assertEqual(docker["mode"], "rootless")
        self.assertIs(docker["daemon_local"], True)
        self.assertNotIn("docker_locality", self.ready()["blocking"])

    def test_52_remote_ssh_docker(self):
        docker = self.docker_case("ssh://synthetic@remote.invalid")
        self.assertEqual(docker["locality"]["status"], "remote")
        self.assertIn("docker_locality", self.ready()["blocking"])

    def test_53_remote_tcp_docker(self):
        docker = self.docker_case("tcp://192.0.2.10:2376",
                                  env={"DOCKER_HOST": "tcp://192.0.2.10:2376"})
        self.assertEqual(docker["locality"]["status"], "remote")
        self.assertIn("docker_locality", self.ready()["blocking"])

    def test_54_unknown_docker_location(self):
        cases = [
            dict(endpoint=None, context=None),
            dict(endpoint="npipe:////./pipe/docker_engine"),
            dict(socket_present=False),
            dict(changes={"kernel_version": None}),
        ]
        for case in cases:
            with self.subTest(case=case):
                docker = self.docker_case(**case)
                self.assertIsNone(docker["daemon_local"])
                self.assertTrue(docker["locality"]["reasons"])
                self.assertIn("docker_locality", self.ready()["blocking"])
        docker = self.docker_case(changes={"name": "another-synthetic-host"})
        self.assertEqual(docker["locality"]["status"], "different")
        self.assertIn("docker_locality", self.ready()["blocking"])

    def test_55_docker_daemon_absent(self):
        docker = self.docker_case(available=False)
        self.assertFalse(docker["available"])
        self.assertIn("docker_daemon_unavailable", docker["locality"]["reasons"])
        self.assertIn("docker_locality", self.ready()["blocking"])
        code, _, _ = self.run_synthetic("host_audit")
        self.assertEqual(code, 0)

    def test_56_divergent_docker_contexts(self):
        local = "unix:///var/run/docker.sock"
        remote = "ssh://remote.invalid"
        docker = self.docker_case(
            local, context="default", contexts={"default": local, "remote": remote},
            env={"DOCKER_CONTEXT": "remote"})
        self.assertEqual(docker["locality"]["status"], "remote")
        self.assertIn("docker_locality", self.ready()["blocking"])

        docker = self.docker_case(
            local, env={"DOCKER_CONTEXT": "default", "DOCKER_HOST": remote})
        self.assertEqual(docker["locality"]["status"], "unknown")
        self.assertIn("docker_host_and_docker_context_conflict",
                      docker["locality"]["reasons"])

        docker = self.docker_case(
            remote, contexts={"default": remote}, env={"DOCKER_HOST": local})
        self.assertIs(docker["daemon_local"], True)
        self.assertIn("docker_configuration", self.ready()["warnings"])
        self.assertNotIn("docker_locality", self.ready()["blocking"])

    def test_57_docker_credentials_not_recorded(self):
        secret = "SYNTHETIC_DOCKER_SECRET"
        endpoint = f"tcp://user:{secret}@192.0.2.10:2376"
        self.docker_case(endpoint, env={
            "DOCKER_HOST": endpoint, "DOCKER_CERT_PATH": f"/private/{secret}",
            "DOCKER_TLS_VERIFY": "1"})
        _, directory, readiness = self.run_synthetic("host_audit")
        for path in directory.iterdir():
            text = path.read_text(encoding="utf-8")
            self.assertNotIn(secret, text)
            self.assertNotIn(endpoint, text)
        self.assertIn("docker_locality", readiness["blocking"])

    def controlled_wait(self, temperatures, *, timeout=10.0, interval=5.0,
                        collection=0.1, wait=True):
        clock = [0.0]
        sleeps = []
        values = iter(temperatures)

        def load(host, snapshot_fn=None):
            clock[0] += collection
            sample = self.sample(next(values))
            sample["_raw"] = {}
            return sample

        def sleep(seconds):
            sleeps.append(seconds)
            clock[0] += seconds

        with mock.patch.object(time, "sleep",
                               side_effect=AssertionError("real sleep forbidden")), \
                mock.patch.object(audit, "load_sample", side_effect=load) as loader:
            result = audit.stability(
                self.host, dict(audit.LIMITS), wait=wait, timeout=timeout,
                interval=interval, monotonic=lambda: clock[0], sleep=sleep)
        return result, sleeps, loader.call_count

    def test_58_wait_immediate_approval(self):
        result, sleeps, calls = self.controlled_wait([50.0])
        self.assertTrue(result["passed"])
        self.assertEqual((calls, sleeps), (1, []))
        result, sleeps, calls = self.controlled_wait([80.0], wait=False)
        self.assertFalse(result["passed"])
        self.assertEqual((calls, sleeps), (1, []))

    def test_59_wait_multiple_checks(self):
        result, sleeps, calls = self.controlled_wait([80.0, 75.0, 50.0], interval=2.0)
        self.assertTrue(result["passed"])
        self.assertEqual(calls, 3)
        self.assertEqual(sleeps, [2.0, 2.0])
        self.assertEqual(result["samples"][-1]["temperature_c"], 50.0)

    def test_60_wait_synthetic_timeout(self):
        result, sleeps, calls = self.controlled_wait([80.0] * 10, timeout=3.0, interval=1.0)
        self.assertFalse(result["passed"])
        self.assertTrue(result["timed_out"])
        self.assertEqual(result["checks"], len(result["samples"]))
        self.assertLessEqual(sum(sleeps), 3.0)
        result, _, _ = self.controlled_wait([50.0], timeout=1.0, collection=1.5)
        self.assertFalse(result["passed"])
        self.assertIn("deadline_exceeded", result["reasons"])
        self.assertEqual(result["samples"][-1]["temperature_c"], 50.0)

    def test_61_wait_sensor_unavailable(self):
        result, _, _ = self.controlled_wait([None] * 10, timeout=2.0, interval=1.0)
        self.assertFalse(result["passed"])
        self.assertTrue(result["timed_out"])
        self.assertIn("temperature:unavailable", result["reasons"])

    def test_62_wait_sleep_limited_to_remaining_time(self):
        result, sleeps, _ = self.controlled_wait(
            [80.0, 80.0], timeout=3.0, interval=5.0, collection=0.5)
        self.assertEqual(sleeps, [2.5])
        self.assertEqual(result["checks"], 2)
        self.assertEqual(result["wait_sec"], 3.5)

    def test_63_wait_uses_no_real_sleep(self):
        original_time = self.host.common.time
        result = self.wait_with([80.0, 50.0])
        self.assertTrue(result["passed"])
        self.assertIs(self.host.common.time, original_time)
        self.assertAlmostEqual(result["wait_sec"], 5.2)

    def test_64_common_default_wait_behavior(self):
        common = self.host.common
        clock = [0.0]
        sleeps = []
        snapshots = iter([
            {"temperature_max_c": 80.0, "loadavg_1m": 0.1, "cpu_percent_prior": 1.0},
            {"temperature_max_c": 80.0, "loadavg_1m": 0.1, "cpu_percent_prior": 1.0},
            {},
        ])

        def sleep(seconds):
            sleeps.append(seconds)
            clock[0] += seconds

        fake = SimpleNamespace(perf_counter=lambda: clock[0], sleep=sleep)
        with mock.patch.dict(sys.modules, {"time": fake}), \
                mock.patch.object(common, "utc_now_iso", return_value="2026-01-01T00:00:00Z"), \
                mock.patch.object(common, "host_load_snapshot", side_effect=lambda: next(snapshots)), \
                mock.patch.object(common, "cpu_freq_snapshot", return_value={}), \
                mock.patch.object(common, "thermal_throttling_hints", return_value={}), \
                mock.patch.object(common, "git_snapshot", return_value={"commit": COMMIT}):
            result = common.wait_thermal_gate(timeout_sec=7.0)
        self.assertEqual(sleeps, [5.0, 5.0])
        self.assertTrue(result["passed"])
        self.assertFalse(result["timed_out"])
        self.assertEqual(result["n_samples"], 3)
        self.assertEqual(result["max_tctl_c_threshold"], 65.0)
        self.assertEqual(set(result), {
            "label", "timestamp_utc", "passed", "timed_out", "sensor",
            "max_tctl_c_threshold", "max_load1_threshold", "max_cpu_pct_threshold",
            "wait_sec", "final", "n_samples", "git",
        })
        defaults = inspect.signature(common.wait_thermal_gate).parameters
        self.assertEqual(defaults["timeout_sec"].default, 600.0)
        self.assertEqual(defaults["poll_sec"].default, 5.0)

    def test_65_final_inventory_after_stability(self):
        initial = copy.deepcopy(self.current)
        final = copy.deepcopy(self.current)
        final["interference"]["temperature"]["value_c"] = 80.0
        stable = {"passed": True, "reasons": [], "samples": [], "approval_condition": {}}
        with mock.patch.object(audit, "collect", side_effect=[initial, final]) as collector, \
                mock.patch.object(audit, "stability", return_value=stable):
            code, _, readiness = audit.run_audit(self.host, self.args(wait=True))
        self.assertEqual(collector.call_count, 2)
        self.assertEqual(code, 1)
        self.assertFalse(readiness["stability"]["final_recheck"]["passed"])
        self.assertIn("temperature_tctl_c", readiness["blocking"])

    def refresh_certs(self):
        self.current["certificates"] = audit.certificate_inventory(self.certs)
        fixture = self.repo / "tests/test_tls_persistent_revocation.py"
        self.current["certificates"]["temporary_pki_fixture_available"] = fixture.is_file()

    def test_66_initial_audit_without_certificates(self):
        self.current["certificates"] = audit.certificate_inventory(None)
        code, _, readiness = self.run_synthetic("host_audit")
        self.assertEqual(code, 0)
        self.assertIn("certificates", readiness["warnings"])
        code, _, readiness = self.run_synthetic("host_ready")
        self.assertEqual(code, 0)
        self.assertEqual(readiness["host_readiness"]["status"], "ready")
        self.assertEqual(readiness["campaign_dependencies"]["status"], "pending")

    def test_67_complete_certificate_prerequisites_per_stage(self):
        for campaign in audit.PLAN_PATHS:
            with self.subTest(campaign=campaign):
                self.make_review_plan(campaign)
                code, _, readiness = self.review_run(campaign)
                self.assertEqual(code, 0, readiness["blocking"])
                check = next(c for c in readiness["checks"] if c["criterion"] == "certificates")
                self.assertFalse(check["value"]["mtls_connection_verified"])

    def test_68_missing_required_certificate_blocks_definitive_admission(self):
        self.make_review_plan("integrated_band_profile")
        (self.certs / "domain_proxy.key").unlink()
        self.refresh_certs()
        code, _, readiness = self.review_run("integrated_band_profile")
        self.assertEqual(code, 1)
        self.assertIn("certificates", readiness["blocking"])
        self.write(self.certs / "domain_proxy.key", "SYNTHETIC_PRIVATE_KEY_CONTENT")
        original_access = os.access

        def access(path, mode):
            if Path(path) == self.certs / "server.key":
                return False
            return original_access(path, mode)

        with mock.patch.object(audit.os, "access", side_effect=access):
            self.refresh_certs()
        self.assertEqual(self.current["certificates"]["files"]["server.key"]["status"],
                         "unreadable")
        code, _, readiness = self.review_run("integrated_band_profile")
        self.assertEqual(code, 1)
        self.assertIn("certificates", readiness["blocking"])

    def test_69_readiness_polling_sensitivity_missing_ecdsa_certificate(self):
        self.make_review_plan("readiness_polling_sensitivity")
        (self.certs / "server-ecc.cert").unlink()
        self.refresh_certs()
        code, _, readiness = self.review_run("readiness_polling_sensitivity")
        self.assertEqual(code, 1)
        self.assertIn("certificates", readiness["blocking"])
        check = next(c for c in readiness["checks"] if c["criterion"] == "certificates")
        self.assertFalse(check["value"]["freeze_ready"])

    def test_70_optional_ecdsa_listener(self):
        self.make_review_plan("integrated_band_profile")
        (self.certs / "server-ecc.cert").unlink()
        (self.certs / "server-ecc.key").unlink()
        self.refresh_certs()
        code, _, readiness = self.review_run("integrated_band_profile")
        self.assertEqual(code, 0, readiness["blocking"])
        self.assertNotIn("ecdsa_listener", readiness["warnings"])

        self.write(self.certs / "server-ecc.cert", "synthetic ecc certificate")
        self.refresh_certs()
        code, _, readiness = self.review_run("integrated_band_profile")
        self.assertEqual(code, 0, readiness["blocking"])
        self.assertIn("ecdsa_listener", readiness["warnings"])

    def test_71_persistent_mtls_revocation_temporary_pki_generated_during_execution(self):
        self.make_review_plan("persistent_mtls_revocation")
        shutil.rmtree(self.certs)
        self.refresh_certs()
        code, _, readiness = self.review_run("persistent_mtls_revocation")
        self.assertEqual(code, 0, readiness["blocking"])
        check = next(c for c in readiness["checks"] if c["criterion"] == "certificates")
        self.assertEqual(check["status"], "not_applicable")
        self.assertIn("crl/ca.crl.pem", check["value"]["generated_at_runtime"])
        self.assertFalse(self.certs.exists())

    def test_72_frozen_public_certificate_hash_mismatch(self):
        self.make_review_plan("readiness_polling_sensitivity")
        self.write(self.certs / "server.cert", "changed synthetic public certificate")
        self.refresh_certs()
        code, _, readiness = self.review_run("readiness_polling_sensitivity")
        self.assertEqual(code, 1)
        self.assertIn("certificate_integrity:readiness_polling_sensitivity:server.cert",
                      readiness["blocking"])

    def test_73_private_keys_never_read_or_recorded(self):
        path = self.make_review_plan("readiness_polling_sensitivity")
        original_open = builtins.open
        original_io_open = io.open

        def guarded(opener):
            def call(file, *args, **kwargs):
                if isinstance(file, (str, os.PathLike)) and str(file).endswith(".key"):
                    raise AssertionError("private key content accessed")
                return opener(file, *args, **kwargs)
            return call

        with mock.patch("builtins.open", side_effect=guarded(original_open)), \
                mock.patch("io.open", side_effect=guarded(original_io_open)):
            self.refresh_certs()
            code, directory, readiness = self.review_run("readiness_polling_sensitivity")
        self.assertEqual(code, 0, readiness["blocking"])
        secret = "SYNTHETIC_PRIVATE_KEY_CONTENT"
        secret_hash = hashlib.sha256(secret.encode()).hexdigest()
        for artifact in directory.iterdir():
            text = artifact.read_text(encoding="utf-8")
            self.assertNotIn(secret, text)
            self.assertNotIn(secret_hash, text)

        data = json.loads(path.read_text())
        data["cert_sha256"]["server.key"] = "invalid"
        body = {k: v for k, v in data.items() if k not in ("created_utc", "plan_sha256")}
        data["plan_sha256"] = self.canonical(body)
        self.write(path, data)
        with mock.patch("builtins.open", side_effect=guarded(original_open)), \
                mock.patch("io.open", side_effect=guarded(original_io_open)):
            self.assert_frozen("failed", target="readiness_polling_sensitivity")



    def record_historical_image_tags(self):
        for directory in audit.history_compat.PUBLISHED_CAMPAIGN_DIRS.values():
            path = self.repo / audit.HISTORICAL / "meta/campaigns" / directory / "protocol_frozen.json"
            data = json.loads(path.read_text())
            data["image_tag"] = "sas-agent:historical"
            self.write(path, data)

    def test_72_different_tags_with_same_image_id(self):
        self.record_historical_image_tags()
        baseline = audit.load_historical(self.host)
        result = audit.compare(self.host, baseline, self.current)
        for campaign in audit.CAMPAIGNS:
            eq = result["production_equivalence"][campaign]
            self.assertEqual(eq["historical_image_tag"], "sas-agent:historical")
            self.assertEqual(eq["current_image_tag"], "sas-agent:evaluation")
            self.assertFalse(eq["image_tag_equivalent"])
            self.assertTrue(eq["image_id_equivalent"])
            self.assertEqual(eq["image_comparison"], "different_tags_same_image")
            self.assertEqual(eq["image_content_assessment"], "same_immutable_image_id")

    def test_73_different_image_ids_regardless_of_tags(self):
        self.record_historical_image_tags()
        baseline = audit.load_historical(self.host)
        self.current["docker"]["image_id"] = OTHER_IMAGE
        for tag in ("sas-agent:historical", "sas-agent:evaluation"):
            with self.subTest(tag=tag):
                self.current["docker"]["image_tag"] = tag
                result = audit.compare(self.host, baseline, self.current)
                for campaign in audit.CAMPAIGNS:
                    eq = result["production_equivalence"][campaign]
                    self.assertFalse(eq["image_id_equivalent"])
                    self.assertEqual(eq["image_comparison"], "different_image_ids")
                    self.assertEqual(eq["image_content_assessment"],
                                     "not_verified_without_starting_container")
        self.current["docker"]["image_id"] = None
        result = audit.compare(self.host, baseline, self.current)
        self.assertEqual(result["production_equivalence"][audit.CAMPAIGNS[0]]["image_comparison"],
                         "unavailable")

    def test_74_distinct_historical_datasets_and_thermal_records(self):
        datasets = (
            ("historical_baseline_20261112", "full_integral", COMMIT, {
                "timestamp_utc": "2026-11-12T10:00:00Z",
                "passed": True, "sensor": "k10temp:Tctl",
                "max_tctl_c_threshold": 65.0,
                "max_load1_threshold": 1.0, "max_cpu_pct_threshold": 10.0,
            }, 51.5),
            ("historical_baseline_20261113", "complementary", OTHER_COMMIT, {
                "timestamp_utc": "2026-11-13T11:00:00Z",
                "passed": False, "sensor": "synthetic:fallback",
                "max_tctl_c_threshold": 63.0,
                "max_load1_threshold": 0.8, "max_cpu_pct_threshold": 8.0,
            }, 67.5),
        )
        for _, directory, commit, expected, observed in datasets:
            self.write(self.repo / audit.HISTORICAL / "meta/host_telemetry" / directory
                       / "thermal_gate_test.json", {
                           "label": "thermal_gate",
                           **expected,
                           "timed_out": not expected["passed"],
                           "wait_sec": 0.0,
                           "final": {"temperature_tctl_c": observed},
                           "n_samples": 1,
                           "git": {"commit": commit},
                       })
        history = self.repo / audit.HISTORICAL
        before = {str(p.relative_to(history)): p.read_bytes()
                  for p in history.rglob("*") if p.is_file()}
        baseline = audit.load_historical(self.host)
        self.assertEqual(set(baseline["campaigns"]), {d[0] for d in datasets})
        for campaign, directory, commit, expected, observed in datasets:
            with self.subTest(campaign=campaign):
                entry = baseline["campaigns"][campaign]
                self.assertEqual(entry["fields"]["git.commit"]["value"], commit)
                self.assertEqual(len(entry["thermal_records"]), 1)
                thermal = entry["thermal_records"][0]
                source = (f"{audit.HISTORICAL}/meta/host_telemetry/{directory}"
                          "/thermal_gate_test.json")
                self.assertEqual(thermal, {"source": source, **expected})
                original = json.loads((self.repo / thermal["source"]).read_text())
                self.assertEqual(original["final"]["temperature_tctl_c"], observed)
                self.assertEqual(original["git"]["commit"], commit)
                self.assertNotEqual(thermal["max_tctl_c_threshold"], observed)
                self.assertNotIn("max_tctl_c", thermal)
                self.assertEqual(thermal["sensor"], expected["sensor"])
                self.assertIs(thermal["passed"], expected["passed"])
                self.assertEqual(thermal["passed"],
                                 observed <= thermal["max_tctl_c_threshold"])
        after = {str(p.relative_to(history)): p.read_bytes()
                 for p in history.rglob("*") if p.is_file()}
        self.assertEqual(before, after)

        # A missing dataset must not be replaced by the other dataset.
        shutil.rmtree(history / "meta/campaigns/complementary")
        baseline = audit.load_historical(self.host)
        self.assertEqual(
            baseline["campaigns"]["historical_baseline_20261112"]["fields"]["git.commit"]["value"],
            COMMIT)
        self.assertIsNone(
            baseline["campaigns"]["historical_baseline_20261113"]["fields"]["git.commit"]["value"])

    def test_historical_comparison_preserves_campaign_provenance(self):
        self.record_historical_image_tags()
        baseline = audit.load_historical(self.host)
        first, second = audit.CAMPAIGNS
        self.write(self.repo / "main.py", "synthetic production\n")
        blob = audit.git_blob_hash(self.repo / "main.py", 40)
        baseline["campaigns"][first]["production_tree"] = {"main.py": blob}
        baseline["campaigns"][second]["production_tree"] = {"main.py": "0" * 40}
        self.current["git"]["production_sha256"] = {"main.py": "synthetic"}
        baseline["campaigns"][second]["fields"]["docker.image_id"] = {
            "value": OTHER_IMAGE,
            "source": "synthetic-second-campaign#image_id",
            "observations": [{"value": OTHER_IMAGE,
                              "source": "synthetic-second-campaign#image_id"}],
        }
        baseline["campaigns"][second]["configuration"]["image_tag"] = {
            "value": "sas-agent:evaluation", "source": "synthetic-second-campaign#image_tag"}

        result = audit.compare(self.host, baseline, self.current)
        rows = {(r["campaign"], r["field"]): r for r in result["rows"]}
        for campaign, commit in ((first, COMMIT), (second, OTHER_COMMIT)):
            with self.subTest(campaign=campaign):
                fields = baseline["campaigns"][campaign]["fields"]
                eq = result["production_equivalence"][campaign]
                self.assertEqual(eq["historical_commit"], commit)
                self.assertEqual(eq["historical_image_id"], fields["docker.image_id"]["value"])
                self.assertEqual(eq["current_image_id"], IMAGE)
                self.assertEqual(rows[campaign, "production.source_tree"]["historical_source"],
                                 f"git:{commit}")
                for field in ("git.commit", "docker.image_id", "os.version"):
                    self.assertEqual(rows[campaign, field]["historical"], fields[field]["value"])
                    self.assertEqual(rows[campaign, field]["historical_source"],
                                     fields[field]["source"])
                self.assertEqual(fields["os.version"]["value"], "24.04.5")
                self.assertEqual(fields["os.version"]["source"],
                                 fields["os.distribution"]["source"])

        a = result["production_equivalence"][first]
        b = result["production_equivalence"][second]
        self.assertEqual(a["image_comparison"], "different_tags_same_image")
        self.assertEqual(a["historical_image_tag"], "sas-agent:historical")
        self.assertTrue(a["production_source_equivalent"])
        self.assertEqual(a["changed_production_files"], [])
        self.assertEqual(b["image_comparison"], "different_image_ids")
        self.assertTrue(b["image_tag_equivalent"])
        self.assertFalse(b["production_source_equivalent"])
        self.assertEqual(b["changed_production_files"], ["main.py"])

        directory = audit.write_artifacts(self.host, self.out, "host_audit", {
            "snapshot": self.current, "baseline": baseline, "comparison": result,
            "readiness": {
                "comparability": {"production_equivalence": result["production_equivalence"]},
                "stability": {"samples": []}, "recommendations": [],
            },
        })
        saved = json.loads((directory / "historical_baseline.json").read_text())
        readiness = json.loads((directory / "readiness.json").read_text())
        self.assertEqual(readiness["comparability"]["production_equivalence"],
                         result["production_equivalence"])
        with (directory / "environment_comparison.csv").open(newline="", encoding="utf-8") as fh:
            csv_rows = {(r["campaign"], r["field"]): r for r in csv.DictReader(fh)}
        for campaign in audit.CAMPAIGNS:
            eq = readiness["comparability"]["production_equivalence"][campaign]
            for field, key in (("git.commit", "historical_commit"),
                               ("docker.image_id", "historical_image_id")):
                recorded = saved["campaigns"][campaign]["fields"][field]
                self.assertEqual(csv_rows[campaign, field]["historical"], eq[key])
                self.assertEqual(csv_rows[campaign, field]["historical"], recorded["value"])
                self.assertEqual(csv_rows[campaign, field]["historical_source"], recorded["source"])
            self.assertEqual(csv_rows[campaign, "production.source_tree"]["historical_source"],
                             f"git:{eq['historical_commit']}")

    def test_missing_historical_comparison_values_remain_null(self):
        first, second = audit.CAMPAIGNS
        for case in ("null", "absent", "no_fields"):
            with self.subTest(case=case):
                baseline = audit.load_historical(self.host)
                entry = baseline["campaigns"][second]
                if case == "null":
                    for field in ("git.commit", "docker.image_id"):
                        entry["fields"][field] = {"value": None, "source": None, "observations": []}
                elif case == "absent":
                    for field in ("git.commit", "docker.image_id"):
                        entry["fields"].pop(field)
                else:
                    entry["fields"] = {}
                entry["configuration"].pop("image_tag", None)
                entry["production_tree"] = {}
                result = audit.compare(self.host, baseline, self.current)
                eq = result["production_equivalence"][second]
                for key in ("historical_commit", "historical_image_id", "historical_image_tag",
                            "image_id_equivalent", "image_tag_equivalent"):
                    self.assertIsNone(eq[key], key)
                self.assertEqual(eq["image_comparison"], "unavailable")
                self.assertEqual(eq["image_content_assessment"], "unavailable")
                source = next(r for r in result["rows"] if r["campaign"] == second
                              and r["field"] == "production.source_tree")
                self.assertIsNone(source["historical_source"])
                self.assertEqual(result["production_equivalence"][first]["historical_commit"],
                                 COMMIT)
                self.assertEqual(result["production_equivalence"][first]["historical_image_id"],
                                 IMAGE)

    def test_75_only_exact_known_local_archives_are_recognized(self):
        known = [
            "tnsm-2026-12135-complementary-20261113T141440Z.tar.gz",
            "tnsm-2026-12135-complementary-20261113T141440Z.tar.gz.sha256",
        ]
        unknown = [known[0] + ".bak", "benchmarks/" + known[0]]
        for name in known + unknown:
            self.write(self.repo / name, "synthetic")
        self.git_status = "".join(f"?? {name}\0" for name in known + unknown)
        git = audit.git_inventory(self.host)
        self.assertEqual(git["known_historical_archives_untracked"], sorted(known))
        self.assertEqual(git["other_untracked_count"], 2)
        self.assertEqual(git["other_untracked_experimental_count"], 1)
        self.assertEqual(
            audit.history_compat.known_local_archives({"known_complementary_untracked": known}),
            known)
        for name in known + unknown:
            self.assertEqual((self.repo / name).read_text(), "synthetic")

    def test_76_frozen_protocol_keeps_image_and_component_checks(self):
        self.make_review_plan()
        self.assert_frozen()
        protocol = self.out / "meta/protocol_frozen.json"
        before = protocol.read_bytes()
        self.current["docker"]["image_id"] = OTHER_IMAGE
        self.assert_frozen("failed")
        self.current["docker"]["image_id"] = IMAGE
        self.current["docker"]["image_tag"] = "sas-agent:historical"
        self.assert_frozen("failed")
        self.assertEqual(protocol.read_bytes(), before)



class DockerInventoryCompatibilityTests(unittest.TestCase):
    write = HostAuditTests.write
    syswrite = HostAuditTests.syswrite
    write_history = HostAuditTests.write_history
    snapshot = HostAuditTests.snapshot
    sample = HostAuditTests.sample
    ready = HostAuditTests.ready
    freeze = HostAuditTests.freeze
    record_historical_image_tags = HostAuditTests.record_historical_image_tags

    def setUp(self):
        HostAuditTests.setUp(self)
        self.docker_setup()

    def docker_setup(self):
        self.write(self.host.p("/var/run/docker.sock"), "")
        self.host.p("/synthetic/docker").mkdir(parents=True, exist_ok=True)
        self.endpoint = "unix:///var/run/docker.sock"
        self.daemon_error = None
        self.unsupported = set()
        self.image_present = True
        self.image_id = IMAGE
        self.docker_calls = []
        self.fields = {
            ".ServerVersion": "29.10.2",
            ".DockerRootDir": "/synthetic/docker",
            ".SecurityOptions": [],
            ".KernelVersion": "6.17.0-test",
            ".OSType": "linux",
            ".OperatingSystem": "Ubuntu",
            ".Architecture": "x86_64",
            ".Name": "synthetic-host",
            ".CgroupVersion": "2",
            ".CgroupDriver": "systemd",
            ".Driver": "overlayfs",
            ".LoggingDriver": "json-file",
            ".NCPU": 16,
            ".MemTotal": 8192,
            ".DefaultRuntime": "runc",
            ".MemoryLimit": True,
            ".SwapLimit": True,
            ".CPUCfsQuota": True,
            ".PidsLimit": True,
        }

    def fake_docker(self, args, **kwargs):
        self.docker_calls.append(list(args))
        self.assertTrue(audit.Host.allowed(args), args)

        def done(stdout="", stderr="", code=0):
            return subprocess.CompletedProcess(args, code, stdout, stderr)

        if args == ["docker", "context", "show"]:
            return done("default\n")
        if args == ["docker", "context", "inspect", "--format",
                    "{{.Endpoints.docker.Host}}", "default"]:
            return done(self.endpoint + "\n") if self.endpoint else done(code=1)
        if args == ["docker", "version", "--format",
                    '{"client":{{if .Client}}{{json .Client.Version}}{{else}}null{{end}},'
                    '"server":{{if .Server}}{{json .Server.Version}}{{else}}null{{end}}}']:
            server = None if self.daemon_error else "29.10.2"
            return done(json.dumps({"client": "29.10.2", "server": server}))
        if args and args[0] == "findmnt":
            self.assertEqual(args, ["findmnt", "--noheadings", "--output", "FSTYPE",
                                    "--target", str(self.host.p("/synthetic/docker"))])
            return done("ext4\n")

        docker_info = len(args) == 4 and args[:3] == ["docker", "info", "--format"]
        image_inspect = (len(args) == 6
                         and args[:4] == ["docker", "image", "inspect", "--format"]
                         and args[5] == "sas-agent:evaluation")
        docker_ps = args in (
            ["docker", "ps", "--format", "{{.ID}}"],
            ["docker", "ps", "--format", audit.template({
                "name": ".Names", "image": ".Image", "ports": ".Ports", "state": ".State"})],
        )
        if not (docker_info or image_inspect or docker_ps):
            raise AssertionError(f"unexpected command: {args}")
        if image_inspect:
            image_fields = {
                "id": ".Id", "digests": ".RepoDigests", "architecture": ".Architecture",
                "os": ".Os", "size": ".Size", "created": ".Created",
            }
            self.assertIn(args[4], (
                audit.template(image_fields),
                audit.template(dict(image_fields, revision=(
                    '(index .Config.Labels "org.opencontainers.image.revision")'))),
            ))
        if docker_info:
            requested = re.findall(r'"([^"]+)":\{\{json (\.[A-Za-z]+)\}\}', args[3])
            self.assertTrue(requested)
            self.assertEqual(args[3], audit.template(dict(requested)))
        if self.daemon_error:
            return done(stderr=self.daemon_error, code=1)
        if docker_info:
            data = {}
            for key, field in requested:
                if field not in self.fields or field in self.unsupported:
                    return done(stderr=f"can't evaluate field {field}", code=1)
                data[key] = self.fields[field]
            return done(json.dumps(data))
        if image_inspect:
            if not self.image_present:
                return done(stderr="No such image", code=1)
            return done(json.dumps({"id": self.image_id, "digests": []}))
        if docker_ps:
            return done("")
        raise AssertionError(f"unexpected command: {args}")

    def fake_disk_usage(self, path):
        self.assertEqual(Path(path), self.host.p("/synthetic/docker"))
        return SimpleNamespace(total=200 * (1 << 30), used=100 * (1 << 30), free=100 * (1 << 30))

    def inventory(self):
        fake_stat = SimpleNamespace(S_ISSOCK=lambda mode: True, S_ISREG=stat.S_ISREG)
        with mock.patch.object(self.host, "run", new=MethodType(audit.Host.run, self.host)), \
                mock.patch.dict(os.environ, {"DOCKER_HOST": "", "DOCKER_CONTEXT": ""}), \
                mock.patch.object(audit.subprocess, "run", side_effect=self.fake_docker), \
                mock.patch.object(audit.subprocess, "Popen",
                                  side_effect=AssertionError("real subprocess forbidden")), \
                mock.patch.object(audit.shutil, "disk_usage", side_effect=self.fake_disk_usage), \
                mock.patch.object(audit, "stat", fake_stat), \
                mock.patch.object(audit.platform, "release", return_value="6.17.0-test"), \
                mock.patch.object(audit.platform, "machine", return_value="x86_64"), \
                mock.patch.object(audit.platform, "node", return_value="synthetic-host"), \
                mock.patch.object(audit.platform, "system", return_value="Linux"):
            docker = audit.docker_inventory(self.host, "sas-agent:evaluation", [19717])
        self.current["docker"] = docker
        return docker

    def test_inventory_restores_original_git_mock(self):
        original = self.host.run
        self.inventory()
        self.assertIs(self.host.run, original)
        baseline = audit.load_historical(self.host)
        self.assertEqual(baseline["campaigns"][audit.CAMPAIGNS[0]]["fields"]["git.commit"]["value"],
                         COMMIT)
        self.assertEqual(self.host.run(["git", "branch", "--show-current"]), "main")
        self.assertIn(["git", "branch", "--show-current"], self.commands)

        with mock.patch.object(audit, "docker_inventory", side_effect=RuntimeError("synthetic")):
            with self.assertRaisesRegex(RuntimeError, "synthetic"):
                self.inventory()
        self.assertIs(self.host.run, original)
        with self.assertRaisesRegex(AssertionError, "real subprocess forbidden"):
            audit.subprocess.run(["git", "status"])

    def assert_essential_inventory(self, docker):
        self.assertIs(docker["available"], True)
        self.assertEqual(docker["server_version"], "29.10.2")
        self.assertIs(docker["daemon_local"], True)
        self.assertEqual(docker["image_id"], IMAGE)
        self.assertEqual(docker["image_status"], "present")
        self.assertEqual(docker["containers"], [])
        self.assertTrue(docker["storage"]["available"])
        self.assertIsNotNone(docker["storage"]["free_gib"])

    def test_cpu_cfs_quota_recognized(self):
        docker = self.inventory()
        self.assert_essential_inventory(docker)
        self.assertIs(docker["resources"]["cpu_cfs_quota"], True)
        info_calls = [a[3] for a in self.docker_calls if a[:2] == ["docker", "info"]]
        self.assertEqual(len(info_calls), 2)
        self.assertIn("{{json .CPUCfsQuota}}", info_calls[1])
        self.assertNotIn(".CpuCfsQuota", " ".join(info_calls))
        self.assertNotIn(".CPUCfsQuota", info_calls[0])
        self.assertEqual(set(docker["optional_fields_status"].values()), {"available"})
        self.assertTrue(self.ready()["admitted"])

    def test_unavailable_optional_field_preserves_essential_inventory(self):
        self.unsupported.add(".CPUCfsQuota")
        docker = self.inventory()
        self.assert_essential_inventory(docker)
        self.assertIsNone(docker["resources"]["cpu_cfs_quota"])
        self.assertEqual(docker["optional_fields_status"]["cpu_cfs_quota"], "unavailable")
        self.assertIs(docker["resources"]["memory_limit"], True)
        self.assertEqual(docker["optional_fields_status"]["memory_limit"], "available")
        readiness = self.ready()
        self.assertTrue(readiness["admitted"])
        self.assertIn("docker_optional_fields", readiness["warnings"])

    def test_legitimate_false_and_zero_values(self):
        self.fields.update({
            ".CPUCfsQuota": False, ".MemoryLimit": False,
            ".SwapLimit": False, ".PidsLimit": False,
            ".NCPU": 0, ".MemTotal": 0,
        })
        self.unsupported.add(".DefaultRuntime")
        docker = self.inventory()
        for key in ("cpu_cfs_quota", "memory_limit", "swap_limit", "pids_limit"):
            self.assertIs(docker["resources"][key], False)
            self.assertEqual(docker["optional_fields_status"][key], "available")
        for key in ("cpus", "memory_bytes"):
            self.assertEqual(docker["resources"][key], 0)
            self.assertIsNotNone(docker["resources"][key])
            self.assertEqual(docker["optional_fields_status"][key], "available")

    def test_null_optional_fields_remain_null(self):
        self.fields[".SwapLimit"] = None
        self.fields[".CgroupVersion"] = None
        docker = self.inventory()
        self.assert_essential_inventory(docker)
        self.assertIsNone(docker["resources"]["swap_limit"])
        self.assertIsNone(docker["cgroup_version"])
        self.assertEqual(docker["optional_fields_status"]["swap_limit"], "unavailable")
        self.assertEqual(docker["optional_fields_status"]["cgroup_version"], "unavailable")

        self.unsupported.update({
            ".CgroupVersion", ".CgroupDriver", ".Driver", ".LoggingDriver",
            ".NCPU", ".MemTotal", ".DefaultRuntime", ".MemoryLimit",
            ".SwapLimit", ".CPUCfsQuota", ".PidsLimit",
        })
        docker = self.inventory()
        self.assert_essential_inventory(docker)
        self.assertTrue(all(v is None for v in docker["resources"].values()))
        self.assertEqual(set(docker["optional_fields_status"].values()), {"unavailable"})

    def assert_daemon_blocked(self, error):
        self.daemon_error = error
        docker = self.inventory()
        self.assertIs(docker["available"], False)
        self.assertIsNone(docker["daemon_local"])
        self.assertIsNone(docker["image_id"])
        self.assertIn("docker_daemon_unavailable", docker["locality"]["reasons"])
        readiness = self.ready()
        self.assertFalse(readiness["admitted"])
        self.assertIn("docker", readiness["blocking"])
        self.assertIn("docker_locality", readiness["blocking"])
        self.assertNotIn(error, json.dumps(docker))
        self.assertEqual(len([a for a in self.docker_calls if a[:2] == ["docker", "info"]]), 1)

    def test_daemon_communication_failure_blocks(self):
        self.assert_daemon_blocked("Cannot connect to the Docker daemon")

    def test_socket_permission_denied_blocks(self):
        self.assert_daemon_blocked(
            "permission denied while trying to connect to the Docker daemon socket")

    def test_remote_daemon_blocks(self):
        self.endpoint = "ssh://remote.invalid"
        self.unsupported.add(".CPUCfsQuota")
        docker = self.inventory()
        self.assertEqual(docker["locality"]["status"], "remote")
        self.assertIs(docker["daemon_local"], False)
        self.assertIn("docker_locality", self.ready()["blocking"])
        self.assertNotIn(self.endpoint, json.dumps(docker))

    def test_unknown_locality_blocks(self):
        for endpoint in (None, "npipe:////./pipe/docker_engine"):
            with self.subTest(endpoint=endpoint):
                self.endpoint = endpoint
                docker = self.inventory()
                self.assertEqual(docker["locality"]["status"], "unknown")
                self.assertIsNone(docker["daemon_local"])
                self.assertIn("docker_locality", self.ready()["blocking"])
        self.endpoint = "unix:///var/run/docker.sock"
        self.fields[".KernelVersion"] = None
        docker = self.inventory()
        self.assertIsNone(docker["daemon_local"])
        self.assertIn("docker_locality", self.ready()["blocking"])

    def test_missing_image_blocks(self):
        self.image_present = False
        self.unsupported.add(".CPUCfsQuota")
        docker = self.inventory()
        self.assertTrue(docker["available"])
        self.assertEqual(docker["image_status"], "missing")
        self.assertIsNone(docker["image_id"])
        self.assertIn("docker_image", self.ready()["blocking"])

    def test_historical_image_under_different_tag(self):
        self.record_historical_image_tags()
        self.freeze(IMAGE)
        docker = self.inventory()
        self.assertEqual(docker["image_tag"], "sas-agent:evaluation")
        self.assertEqual(docker["image_id"], IMAGE)
        comparison = audit.compare(self.host, audit.load_historical(self.host), self.current)
        for campaign in audit.CAMPAIGNS:
            eq = comparison["production_equivalence"][campaign]
            self.assertEqual(eq["image_comparison"], "different_tags_same_image")
        self.assertTrue(self.ready()["admitted"])

        self.image_id = OTHER_IMAGE
        self.inventory()
        self.assertIn("frozen_integrity", self.ready()["blocking"])

    def test_docker_queries_respect_command_allowlist(self):
        for unsupported in (set(), {".CPUCfsQuota"}):
            with self.subTest(unsupported=unsupported):
                self.unsupported = unsupported
                self.docker_calls.clear()
                self.inventory()
                docker_calls = [a for a in self.docker_calls if a[0] == "docker"]
                self.assertTrue(docker_calls)
                for args in docker_calls:
                    self.assertTrue(audit.Host.allowed(args), args)
                    if args != ["docker", "context", "show"]:
                        self.assertIn("--format", args)
                    text = " ".join(args)
                    self.assertNotIn(".Config.Env", text)
                    self.assertNotIn("{{json .}}", text)
        for args in (
            ["docker", "info"],
            ["docker", "tag", IMAGE, "sas-agent:evaluation"],
            ["docker", "pull", "sas-agent:evaluation"],
        ):
            with self.subTest(args=args):
                self.assertFalse(audit.Host.allowed(args))
                with self.assertRaises(ValueError):
                    audit.Host.run(self.host, args)

    def test_synthetic_docker_mock_rejects_unexpected_commands(self):
        docker = self.inventory()
        target = str(self.host.p("/synthetic/docker"))
        self.assertIn(["findmnt", "--noheadings", "--output", "FSTYPE", "--target", target],
                      self.docker_calls)
        self.assertEqual(docker["storage"]["type"], "ext4")
        self.assertEqual(docker["storage"]["free_gib"], 100.0)
        unexpected = [
            ["findmnt"],
            ["findmnt", "--output", "FSTYPE", "--target", target],
            ["findmnt", "--noheadings", "--output", "SOURCE", "--target", target],
            ["findmnt", "--noheadings", "--output", "FSTYPE", "--target", "/"],
            ["findmnt", "--noheadings", "--output", "FSTYPE", "--target", target, "--extra"],
            ["docker", "context", "inspect", "--format", "{{json .}}", "default"],
            ["docker", "version", "--format", "{{json .}}"],
            ["docker", "info", "--format", "{{json .}}"],
            ["docker", "image", "inspect", "--format", "{{json .}}", "sas-agent:evaluation"],
            ["docker", "ps", "--format", "{{json .}}"],
            ["docker", "run", "sas-agent:evaluation"],
            ["uname", "-a"],
        ]
        for daemon_error in (None, "Cannot connect to the Docker daemon"):
            self.daemon_error = daemon_error
            for args in unexpected:
                with self.subTest(args=args, daemon_error=daemon_error):
                    with self.assertRaises(AssertionError):
                        self.fake_docker(args)



if __name__ == "__main__":
    unittest.main()
