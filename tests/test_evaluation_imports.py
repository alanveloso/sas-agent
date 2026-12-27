"""Regression checks for canonical imports, each executed in an isolated process."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

CHILD = r"""
import importlib
import json
import runpy
import sys
import sysconfig
from pathlib import Path
from unittest import mock

root = Path(sys.argv[1]).resolve()
mode = sys.argv[2]
order = json.loads(sys.argv[3])

def audit(event, args):
    if event in ("subprocess.Popen", "os.system", "socket.connect", "socket.bind"):
        raise AssertionError(f"unexpected external operation during import: {event}")

sys.addaudithook(audit)

if mode == "direct":
    script = root / order[0]
    sys.path[0] = str(script.parent)
    sys.argv = [str(script), "--help"]
    try:
        runpy.run_path(str(script), run_name="__main__")
    except SystemExit as exc:
        if exc.code not in (0, None):
            raise
    else:
        raise AssertionError("--help did not exit")
else:
    sys.path.insert(0, str(root))
    if mode == "legacy_paths":
        sys.path.insert(0, str(root / "benchmarks/load"))
        sys.path.insert(0, str(root / "analysis"))
    for name in order:
        importlib.import_module(name)

    for package in ("analysis", "benchmarks.load"):
        directory = root.joinpath(*package.split("."))
        for path in sorted(directory.glob("*.py")):
            if path.stem != "__init__":
                importlib.import_module(f"{package}.{path.stem}")

    collector = importlib.import_module("benchmarks.load.provisioning_validation")
    analysis = importlib.import_module("analysis.provisioning_validation")
    uncertainty = importlib.import_module("analysis.provisioning_uncertainty")
    polling = importlib.import_module("benchmarks.load.readiness_polling_sensitivity")
    integrated = importlib.import_module("tests.test_integrated_band_profile")
    validator = importlib.import_module("analysis.validate_integrated_band_profile")
    provisioning_tests = importlib.import_module("tests.test_provisioning_validation")

    assert collector is not analysis
    assert Path(collector.__file__).resolve() == root / "benchmarks/load/provisioning_validation.py"
    assert Path(analysis.__file__).resolve() == root / "analysis/provisioning_validation.py"
    assert uncertainty.validation is analysis
    assert uncertainty.pv is collector
    assert polling.pv is collector
    assert provisioning_tests.pv is collector
    assert provisioning_tests.analysis is analysis
    assert analysis.evaluate_run is collector.evaluate_run
    assert integrated.validator is validator

    common = importlib.import_module("benchmarks.load.common")
    assert polling.c is common
    assert integrated.common is common
    sentinel = object()
    with mock.patch.object(common, "wait_thermal_gate", sentinel):
        assert polling.c.wait_thermal_gate is sentinel
        assert integrated.common.wait_thermal_gate is sentinel

if mode != "legacy_paths":
    seen = {}
    for name, module in list(sys.modules.items()):
        filename = getattr(module, "__file__", None)
        if not filename:
            continue
        path = Path(filename).resolve()
        if path.suffix == ".py" and path.parent in (root / "analysis", root / "benchmarks/load"):
            if name == "__main__":
                continue
            seen.setdefault(path, []).append(name)
    duplicates = {str(path): names for path, names in seen.items() if len(names) > 1}
    assert not duplicates, duplicates
    for path, names in seen.items():
        parts = path.relative_to(root).with_suffix("").parts
        if parts[-1] == "__init__":
            parts = parts[:-1]
        expected = ".".join(parts)
        assert names == [expected], (str(path), names, expected)

    statistics = sys.modules.get("statistics")
    if statistics is not None:
        stdlib = Path(sysconfig.get_paths()["stdlib"]) / "statistics.py"
        assert Path(statistics.__file__).resolve() == stdlib.resolve(), statistics.__file__
"""


class EvaluationImportTests(unittest.TestCase):
    def run_child(self, mode, order):
        env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
        env.pop("PYTHONPATH", None)
        with tempfile.TemporaryDirectory() as directory:
            result = subprocess.run(
                [sys.executable, "-B", "-c", CHILD, str(ROOT), mode, json.dumps(order)],
                cwd=directory, env=env, text=True, capture_output=True, timeout=60,
            )
        self.assertEqual(result.returncode, 0,
                         f"{mode} {order}\n{result.stdout}\n{result.stderr}")

    def test_module_identity_is_independent_of_import_order(self):
        orders = [
            ["tests.test_integrated_band_profile", "tests.test_persistent_mtls_revocation_bench",
             "tests.test_provisioning_uncertainty", "tests.test_provisioning_validation",
             "tests.test_readiness_polling_sensitivity", "tests.test_evaluation_terminology"],
            ["analysis.provisioning_validation", "benchmarks.load.provisioning_validation"],
            ["benchmarks.load.provisioning_validation", "analysis.provisioning_validation"],
            ["analysis.provisioning_uncertainty", "analysis.readiness_polling_sensitivity"],
            ["benchmarks.load.readiness_polling_sensitivity",
             "benchmarks.load.persistent_mtls_revocation_bench"],
            ["scripts.lib.evaluation_pipeline", "tests.test_evaluation_pipeline"],
        ]
        for order in orders:
            with self.subTest(order=order):
                self.run_child("import", order)

    def test_legacy_search_paths_do_not_change_qualified_imports(self):
        for order in (
            ["analysis.provisioning_validation", "benchmarks.load.provisioning_validation"],
            ["benchmarks.load.persistent_mtls_revocation_bench", "analysis.provisioning_uncertainty"],
        ):
            with self.subTest(order=order):
                self.run_child("legacy_paths", order)

    def test_direct_collectors_and_analyses_outside_project(self):
        scripts = [
            "analysis/provisioning_validation.py",
            "analysis/provisioning_uncertainty.py",
            "analysis/readiness_polling_sensitivity.py",
            "analysis/validate_integrated_band_profile.py",
            "benchmarks/load/provisioning_validation.py",
            "benchmarks/load/readiness_polling_sensitivity.py",
            "benchmarks/load/persistent_mtls_revocation_bench.py",
            "benchmarks/load/integrated_band_profile_bench.py",
        ]
        for script in scripts:
            with self.subTest(script=script):
                self.run_child("direct", [script])


if __name__ == "__main__":
    unittest.main()
