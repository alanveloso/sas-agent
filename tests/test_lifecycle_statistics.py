"""Synthetic lifecycle fixtures only. No campaign, container or service required."""

from __future__ import annotations

import csv
import hashlib
import json
import math
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from analysis import lifecycle_statistics as ls


OPS = ("registration", "spectrumInquiry", "grant", "heartbeat", "relinquishment", "deregistration")
PROFILES = (
    "br_anatel_privativa", "cbrs_winnforum", "lab_custom_3p8", "synth_narrow_5mhz",
    "synth_protections_all_off", "synth_protections_all_on", "synth_short_timers",
    "synth_wide_20mhz",
)
ASC = [1, 2, 3, 4, 5, 6]


class RankTests(unittest.TestCase):
    def test_perfect_agreement_and_known_chi_square_tail(self):
        # Both rank vectors are 1..6, so Q=n(k-1). Reference: chi-square(5) SF at 10.
        r = ls.friedman([ASC, [10, 40, 41, 42, 43, 900]])
        self.assertEqual((r["n_blocks"], r["n_operations"], r["df"]), (2, 6, 5))
        self.assertEqual((r["q0"], r["tie_correction"], r["q"], r["kendall_w"]), (10, 1, 10, 1))
        self.assertAlmostEqual(r["p_value"], 0.07523524614651217, places=14)
        self.assertEqual(r["alpha"], 0.05)
        self.assertFalse(r["reject_null"])

    def test_balanced_ranks(self):
        r = ls.friedman([ASC, ASC[::-1]])
        self.assertEqual(r["rank_sums"], dict.fromkeys(OPS, 7))
        self.assertEqual(r["mean_ranks"], dict.fromkeys(OPS, 3.5))
        self.assertEqual((r["q"], r["kendall_w"], r["p_value"]), (0, 0, 1))

    def test_nontrivial_agreement(self):
        # Centered sums equal one ascending row; W is (1/3)^2.
        r = ls.friedman([ASC, ASC[::-1], ASC])
        self.assertAlmostEqual(r["q"], 5 / 3)
        self.assertAlmostEqual(r["kendall_w"], 1 / 9)

    def test_partial_ties_with_multiple_groups(self):
        ranks, penalty = ls.midranks([8, 1, 5, 1, 8, 1])
        self.assertEqual(ranks, [5.5, 2, 4, 2, 5.5, 2])
        self.assertEqual(penalty, 24 + 6)

    def test_correction_and_mean_ranks(self):
        # One tie of size two: C=1-6/420. Centered rank sums squared sum to 68.5.
        r = ls.friedman([[1, 1, 3, 4, 5, 6], ASC])
        self.assertEqual(r["blocks_with_ties"], 1)
        self.assertEqual(r["mean_ranks"], dict(zip(OPS, [1.25, 1.75, 3, 4, 5, 6])))
        self.assertAlmostEqual(r["q0"], 137 / 14)
        self.assertAlmostEqual(r["tie_correction"], 69 / 70)
        self.assertAlmostEqual(r["q"], 685 / 69)
        self.assertAlmostEqual(r["kendall_w"], 137 / 138)

    def test_identical_partial_ties_still_agree(self):
        r = ls.friedman([[0, 0, 0, 1, 1, 1]] * 40)
        self.assertAlmostEqual(r["kendall_w"], 1)
        self.assertLessEqual(r["kendall_w"], 1)

    def test_all_tied_is_undefined(self):
        r = ls.friedman([[1] * 6, [10] * 6])
        self.assertEqual(r["status"], "all_tied")
        self.assertEqual((r["q0"], r["tie_correction"]), (0, 0))
        for key in ("q", "p_value", "kendall_w", "reject_null"):
            self.assertIsNone(r[key])

    def test_insufficient_blocks(self):
        for blocks in ([], [ASC]):
            r = ls.friedman(blocks)
            self.assertEqual(r["status"], "insufficient_blocks")
            for key in ("q", "kendall_w", "p_value"):
                self.assertIsNone(r[key])

    def test_extreme_tail_uses_relative_accuracy(self):
        # Upper regularized gamma Q(5/2, 50); 1-CDF would round to zero.
        r = ls.friedman([ASC] * 20)
        self.assertEqual(r["q"], 100)
        self.assertTrue(math.isclose(r["p_value"], 5.285148360943219e-20, rel_tol=1e-13))
        self.assertTrue(r["reject_null"])

    def test_reject_invalid_matrices(self):
        for block in (ASC[:-1], [math.nan] * 6, [-1] * 6, [math.inf] * 6):
            with self.subTest(block=block), self.assertRaises(ValueError):
                ls.friedman([ASC, block])


def cycle_rows(cycle, prefix="slot", profile=PROFILES[0]):
    return [
        {"run_id": f"{prefix}-{cycle}-{j}", "profile_id": profile, "cycle": str(cycle),
         "warmup": str(int(cycle <= 3)), "operation": op,
         "client_ms": str(99999 if cycle <= 3 else cycle + j),
         "application_total_ms": "100000", "lifecycle_total_ms": "77777",
         "success": "1", "exit_code": "0", "http_status": "200", "response_code": "0", "error": ""}
        for j, op in enumerate(OPS)
    ]


def exception(cycle):
    return {**cycle_rows(cycle)[0], "operation": "cycle", "client_ms": "", "http_status": "",
            "response_code": "", "success": "", "exit_code": "1", "error": "grant rc=103"}


class CycleTests(unittest.TestCase):
    def test_warmup_is_not_used(self):
        for i in (1, 2, 3):
            audit, _ = ls.audit_cycle(i, cycle_rows(i))
            self.assertEqual(audit["status"], "warmup")
            self.assertFalse(audit["used"])

    def test_operation_ids_do_not_define_pairing(self):
        audit, _ = ls.audit_cycle(4, cycle_rows(4))
        self.assertEqual(len(set(audit["run_ids"])), 6)
        self.assertTrue(audit["used"])

    def test_missing_operation_and_absent_cycle_are_distinct(self):
        partial, _ = ls.audit_cycle(4, cycle_rows(4)[:-1])
        self.assertEqual(partial["missing_operations"], ["deregistration"])
        self.assertEqual(partial["status"], "incomplete")
        self.assertFalse(partial["used"])
        missing, _ = ls.audit_cycle(4, [])
        self.assertEqual(missing["status"], "missing")

    def test_duplicate_and_unknown_operations(self):
        rows = cycle_rows(4)
        for op, problem in (("grant", "duplicate_operation"), ("extra", "unknown_operation:extra")):
            audit, _ = ls.audit_cycle(4, [*rows, {**rows[0], "operation": op, "run_id": "extra"}])
            self.assertIn(problem, audit["problems"])
            self.assertFalse(audit["used"])

    def test_invalid_client_times(self):
        for value in ("", "NA", "-0.01", "NaN", "inf", "-Infinity"):
            with self.subTest(value=value):
                rows = cycle_rows(4)
                rows[2]["client_ms"] = value
                audit, _ = ls.audit_cycle(4, rows)
                self.assertIn("invalid_client_ms:grant", audit["problems"])
                self.assertFalse(audit["used"])

    def test_real_zero_and_outliers_are_retained(self):
        rows = cycle_rows(4)
        rows[0]["client_ms"], rows[1]["client_ms"] = "0", "900000"
        audit, values = ls.audit_cycle(4, rows)
        self.assertTrue(audit["used"])
        self.assertEqual((values["registration"], values["spectrumInquiry"]), (0, 900000))

    def test_sas_and_http_failures_are_auditable(self):
        for field, value in (("http_status", "503"), ("response_code", "103")):
            rows = cycle_rows(4)
            rows[2].update(success="0", exit_code="1", **{field: value})
            audit, _ = ls.audit_cycle(4, rows)
            self.assertEqual(audit["status"], "functional_failure")
            self.assertEqual(audit["failures"], ["grant"])
            self.assertEqual(audit["exception_or_invalid_rows"][2][field], value)

    def test_invalid_or_contradictory_flags(self):
        for field, value in (("success", ""), ("exit_code", "2"), ("http_status", "404"),
                             ("response_code", "1"), ("warmup", "1"), ("error", "unexpected")):
            with self.subTest(field=field):
                rows = cycle_rows(4)
                rows[0][field] = value
                audit, _ = ls.audit_cycle(4, rows)
                self.assertEqual(audit["status"], "structural_error")
                self.assertFalse(audit["used"])

    def test_cycle_exception_preserves_error_not_six_missing_measurements(self):
        audit, _ = ls.audit_cycle(4, [exception(4)])
        self.assertEqual(audit["status"], "functional_failure")
        self.assertEqual(audit["failures"], ["cycle_exception"])
        self.assertEqual(audit["exception_or_invalid_rows"][0]["error"], "grant rc=103")
        mixed, _ = ls.audit_cycle(4, [exception(4), *cycle_rows(4)])
        self.assertEqual(mixed["status"], "structural_error")


class CampaignTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name) / "lifecycle"
        self.out = Path(tmp.name) / "results"
        snapshot = mock.patch.object(ls, "git_snapshot", return_value={"commit": "analysis"})
        snapshot.start()
        self.addCleanup(snapshot.stop)

    def add(self, index=0, *, rows=None, **changes):
        profile, rep = PROFILES[index // 5], index % 5 + 1
        folder = self.root / profile / f"rep{rep}"
        folder.mkdir(parents=True, exist_ok=True)
        if rows is None:
            rows = [r for i in range(1, 34) for r in cycle_rows(i, str(index), profile)]
            for r in rows:
                if r["warmup"] == "0":
                    r["client_ms"] = str(int(r["client_ms"]) + 10 * index)
        with (folder / "lifecycle_decomp_raw.csv").open("w", newline="", encoding="utf-8") as fh:
            writer = csv.DictWriter(fh, fieldnames=list(cycle_rows(1)[0]))
            writer.writeheader()
            writer.writerows(rows)
        manifest = {
            "experiment": "lifecycle_decomp", "profiles": [profile], "operations": OPS,
            "seed": 43 + index, "n": 30, "warmup": 3, "failures": 0,
            "timestamp_utc": f"2026-11-12T21:{index:02d}:00Z",
            "git": {"commit": "a" * 40, "dirty": True}, "certs_fingerprint": "b" * 64,
            "script_hashes": {"lifecycle_decomp_bench.py": "c" * 64},
            "image": {"tag": "article", "digest": "example@sha256:" + "d" * 64},
            "platform": "Linux", "node": "test", "python_version": "3.12",
            "packages": {"httpx": "0.28.1"}, **changes,
        }
        (folder / "lifecycle_decomp_manifest.json").write_text(json.dumps(manifest))
        gate = {"label": "lifecycle_decomp", "passed": True, "timed_out": False}
        (folder / "thermal_gate_lifecycle_decomp.json").write_text(json.dumps(gate))
        return folder

    def test_full_design_and_separate_profiles(self):
        for i in range(40):
            self.add(i)
        with mock.patch.object(ls, "chi2_sf_5", wraps=ls.chi2_sf_5) as survival:
            report = ls.analyze(self.root)
            survival.assert_called_once_with(200)
        self.assertEqual(report["primary"]["status"], "valid")
        self.assertEqual(report["primary"]["n_blocks"], 40)
        self.assertEqual(report["primary"]["q"], 200)
        self.assertEqual(report["counts"]["measured_cycles"], {"valid": 1200})
        self.assertEqual(report["counts"]["warmup_cycles"], {"warmup": 120})
        self.assertEqual(report["counts"]["raw_records"], 7920)
        self.assertIsNone(report["complementary_complete_cases"])
        self.assertEqual(len(report["deployment_medians"]), 40)
        first, second = report["deployment_medians"][:2]
        self.assertEqual([first[op] for op in OPS], [18.5, 19.5, 20.5, 21.5, 22.5, 23.5])
        self.assertEqual(second["registration"], 28.5)
        self.assertEqual([first["repetition"], second["repetition"]], [1, 2])
        self.assertEqual((first["used"], first["complete"], first["warmup_observed"]), (30, 30, 3))
        global_reg = report["operation_statistics"][0]
        self.assertEqual((global_reg["median_ms"], global_reg["rank_sum"]), (213.5, 40))
        self.assertEqual((global_reg["q1_ms"], global_reg["q3_ms"]), (116, 311))
        self.assertEqual(global_reg["iqr_ms"], 195)
        profiles = report["profile_statistics"]
        self.assertEqual(len(profiles), 48)
        for i, profile in enumerate(PROFILES):
            reg = profiles[6 * i]
            self.assertEqual(reg["profile_id"], profile)
            self.assertEqual((reg["deployments"], reg["valid_cycles"]), (5, 150))
            self.assertEqual(reg["median_ms"], 38.5 + 50 * i)
            self.assertEqual(reg["ascending_rank_groups"], [[op] for op in OPS])
            self.assertEqual(reg["kendall_w"], 1)
            self.assertNotIn("p_value", reg)

    def test_one_real_loss_blocks_primary_even_with_all_deployments_present(self):
        for i in range(1, 40):
            self.add(i)
        self.add(rows=[exception(4)] + [r for i in range(1, 34) if i != 4 for r in cycle_rows(i)],
                 failures=1)
        report = ls.analyze(self.root)
        self.assertEqual(report["counts"]["observed_blocks"], 40)
        self.assertEqual(report["primary"]["status"], "incomplete")
        self.assertIsNone(report["primary"]["kendall_w"])
        self.assertEqual(report["complementary_complete_cases"]["n_blocks"], 39)
        self.assertEqual(report["profile_statistics"][0]["deployments"], 4)
        self.assertEqual(report["profile_statistics"][0]["valid_cycles"], 149)
        self.assertEqual(report["profile_statistics"][0]["eligible_cycles"], 120)

    def test_joint_exclusion_and_incomplete_design(self):
        rows = [r for i in range(1, 34) if i != 4 for r in cycle_rows(i)]
        rows = [r for r in rows if not (r["cycle"] == "5" and r["operation"] == "heartbeat")]
        self.add(rows=rows)
        self.add(1)
        self.add(2)
        report = ls.analyze(self.root)
        block = report["deployment_medians"][0]
        self.assertEqual((block["observed"], block["missing"], block["invalid"]), (29, 1, 1))
        self.assertEqual(block["used"], 28)
        # All six columns use 6..33 (median 19.5), including operations present in cycle 5.
        self.assertEqual([block[o] for o in OPS], [19.5, 20.5, 21.5, 22.5, 23.5, 24.5])
        self.assertFalse(block["eligible"])
        self.assertEqual(report["primary"]["status"], "incomplete")
        self.assertIsNone(report["primary"]["p_value"])
        self.assertEqual(report["complementary_complete_cases"]["n_blocks"], 2)
        self.assertEqual(report["operation_statistics"][0]["median_ms"], 33.5)
        self.assertIsNone(report["deployment_medians"][3]["grant"])

    def test_internal_replication_does_not_create_blocks(self):
        # Compare 30 observations with a duplicated 15-cycle series of the same median.
        self.add(1)
        results = []
        for series in ([1] * 14 + [2] * 2 + [3] * 14, ([0] * 7 + [2] + [8] * 7) * 2):
            rows = [r for i in range(1, 34) for r in cycle_rows(i)]
            for r in rows:
                if r["warmup"] == "0":
                    r["client_ms"] = str(series[int(r["cycle"]) - 4] + OPS.index(r["operation"]))
            self.add(rows=rows)
            report = ls.analyze(self.root)
            self.assertEqual(report["deployment_medians"][0]["grant"], 4)
            results.append(report["complementary_complete_cases"])
        self.assertEqual(results[0]["n_blocks"], 2)
        self.assertEqual(results[0], results[1])

    def test_decimal_medians_preserve_ties(self):
        rows = [r for i in range(1, 34) for r in cycle_rows(i)]
        for r in rows:
            if r["operation"] == "registration":
                r["client_ms"] = "0.1" if int(r["cycle"]) <= 18 else "0.2"
            if r["operation"] == "spectrumInquiry":
                r["client_ms"] = "0.15"
        self.add(rows=rows)
        block = ls.analyze(self.root)["deployment_medians"][0]
        self.assertEqual(block["registration"], 0.15)
        self.assertEqual(block["registration"], block["spectrumInquiry"])

    def test_exception_and_manifest_count(self):
        rows = [r for i in range(1, 33) for r in cycle_rows(i)] + [exception(33)]
        self.add(rows=rows, failures=1)
        report = ls.analyze(self.root)
        block = report["deployment_medians"][0]
        self.assertEqual((block["failed_cycles"], block["used"]), (1, 29))
        self.assertEqual(block["issues"], ["measured_incomplete"])
        self.assertEqual(report["cycle_audit"][32]["failures"], ["cycle_exception"])
        self.add(rows=rows, failures=0)
        block = ls.analyze(self.root)["deployment_medians"][0]
        self.assertIn("manifest_failure_count_mismatch", block["issues"])

    def test_missing_warmup_is_not_a_complete_case(self):
        self.add(rows=[r for i in range(2, 34) for r in cycle_rows(i)])
        block = ls.analyze(self.root)["deployment_medians"][0]
        self.assertEqual(block["used"], 30)
        self.assertFalse(block["eligible"])
        self.assertIn("warmup_incomplete", block["issues"])

    def test_failed_thermal_gate_keeps_observations_for_audit(self):
        folder = self.add()
        (folder / ls.GATE).write_text(json.dumps({
            "label": "lifecycle_decomp", "passed": False, "timed_out": True,
        }))
        block = ls.analyze(self.root)["deployment_medians"][0]
        self.assertEqual(block["issues"], ["thermal_gate_unverified"])
        self.assertEqual(block["registration"], 18.5)
        self.assertFalse(block["eligible"])

    def test_unplanned_cycle_and_malformed_header(self):
        folder = self.add(rows=cycle_rows(34))
        with self.assertRaisesRegex(ValueError, "unexpected cycle"):
            ls.analyze(self.root)
        (folder / ls.RAW).write_text("run_id,cycle,client_ms,client_ms\n")
        with self.assertRaisesRegex(ValueError, "CSV header"):
            ls.analyze(self.root)

    def test_missing_evidence_never_becomes_a_zero_latency(self):
        for name in (ls.RAW, ls.MANIFEST, ls.GATE):
            with self.subTest(name=name):
                folder = self.add()
                (folder / name).unlink()
                report = ls.analyze(self.root)
                self.assertIn(f"missing:{name}", report["deployment_medians"][0]["issues"])
                self.assertIsNone(report["operation_statistics"][0]["median_ms"])
                self.assertEqual(report["complementary_complete_cases"]["status"], "insufficient_blocks")

    def test_incompatible_manifest(self):
        for field, value in (("profiles", [PROFILES[1]]), ("experiment", "lifecycle_sustained"),
                             ("n", 3), ("warmup", 1), ("operations", OPS[::-1])):
            self.add(**{field: value})
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, field):
                ls.analyze(self.root)

    def test_other_profile_in_csv(self):
        self.add(rows=cycle_rows(4, profile=PROFILES[1]))
        with self.assertRaisesRegex(ValueError, "profile_id"):
            ls.analyze(self.root)

    def test_incompatible_provenance(self):
        self.add()
        for key, change in (
            ("image_digest", {"image": {"tag": "article", "digest": "example@sha256:" + "f" * 64}}),
            ("collector_sha256", {"script_hashes": {"lifecycle_decomp_bench.py": "e" * 64}}),
            ("base_seed", {"seed": 43}), ("commit", {"git": {"commit": "e" * 40, "dirty": True}}),
        ):
            self.add(1, **change)
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, key):
                ls.analyze(self.root)

    def test_copied_deployment_rejected(self):
        folder = self.add()
        other = self.add(1)
        (other / ls.RAW).write_bytes((folder / ls.RAW).read_bytes())
        with self.assertRaisesRegex(ValueError, "duplicate run_id"):
            ls.analyze(self.root)

    def test_unplanned_repetition(self):
        folder = self.add()
        folder.rename(folder.with_name("rep6"))
        with self.assertRaisesRegex(ValueError, "unexpected repetition"):
            ls.analyze(self.root)

    def cli(self, out):
        return ls.main(["--input-dir", str(self.root), "--out-dir", str(out)])

    def test_output_protection(self):
        folder = self.add()
        self.out.mkdir()
        with mock.patch.object(ls, "analyze") as analyze, mock.patch("sys.stderr"):
            for out in (self.out, folder, folder / "new", ls.ROOT / "evidence/experiments/new"):
                self.assertEqual(self.cli(out), 2)
            analyze.assert_not_called()

    def test_reproducible_outputs_and_hashes(self):
        folder = self.add()
        self.add(1)
        before = (folder / ls.RAW).read_bytes()
        other = self.out.with_name("second")
        self.assertEqual(self.cli(self.out), 0)
        self.assertEqual(self.cli(other), 0)
        self.assertEqual((folder / ls.RAW).read_bytes(), before)
        names = {"lifecycle_statistics.json", "deployment_medians.csv", "operation_statistics.csv",
                 "profile_statistics.csv", "cycle_audit.csv"}
        self.assertEqual({p.name for p in self.out.iterdir()}, names)
        for name in names:
            self.assertEqual((self.out / name).read_bytes(), (other / name).read_bytes())
        report = json.loads((self.out / "lifecycle_statistics.json").read_text())
        self.assertEqual(report["analysis_commit"], "analysis")
        key = "br_anatel_privativa/rep1/lifecycle_decomp_raw.csv"
        self.assertEqual(report["input_sha256"][key], hashlib.sha256(before).hexdigest())
        self.assertEqual(len(report["input_sha256"]), 6)


if __name__ == "__main__":
    unittest.main()
