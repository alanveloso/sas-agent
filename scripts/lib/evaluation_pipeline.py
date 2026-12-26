"""Orchestrate the opt-in SAS Agent evaluation pipeline; never publish or change Git."""

from __future__ import annotations

import argparse
import csv
import fcntl
import hashlib
import json
import os
import re
import signal
import subprocess
import sys
import time
import unittest
import uuid
from contextlib import ExitStack, contextmanager
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts.lib import experiment_host_audit as audit  # noqa: E402

BAND, PROV, REV, POLL = tuple(audit.PLAN_PATHS)
DESIGN = {
    BAND: dict(count=10, repeats=5, conditions=["selective", "joint"], seed=42,
               populations={"A": 1000, "B": 300, "C": 133}),
    PROV: dict(count=60, repeats=20, scenario="A", total_devices=1500,
               k_values=[1, 3, 5], base_seed=204242, selected_k=3),
    REV: dict(count=30, repetitions=10, scenarios=["A", "B", "C"], pal_wait_sec=10),
    POLL: dict(count=80, blocks=20, seed=304242, waits_ms=[10, 50],
               profiles=["cbrs_winnforum", "br_anatel_privativa"]),
}
DIRS = {name: f"{i}_{name}" for i, name in enumerate(DESIGN, 14)}
PROTOCOL = "meta/protocol_frozen.json"
VERSION = "sas-agent/evaluation-v1"
HISTORY = ROOT / "evidence/experiments"
EVALUATE = "./scripts/evaluate.sh"
ANALYSES = {PROV: PROV, "provisioning_uncertainty": PROV,
            "lifecycle_statistics": None, POLL: POLL}
REQUIRED = {
    BAND, *ANALYSES,
    "persistent_mtls_revocation_bench", "unified_coldstart_readiness",
    "experiment_host_audit", "evaluation_pipeline", "admin_authorization",
    "tls_persistent_revocation", "authorization_lifecycle", "http_mtls_sqlite_recovery",
    "sqlite_crash_recovery",
}
FIXED = dict(SEED="42", SMOKE="0", DRY_RUN="0", PROVISIONING_VALIDATION_SEED="204242",
             PERSISTENT_MTLS_REPETITIONS="10", PERSISTENT_MTLS_SCENARIOS="A,B,C",
             PERSISTENT_MTLS_PAL_WAIT_SEC="10", P4_STARTUP="60", P4_PROV="1.5",
             P4_GRANT_P95="1000", P4_MEM="2048")
HOST_LOCK = Path("/tmp/sas-agent-evaluation.lock")


def require(ok, message):
    if not ok:
        raise ValueError(message)


def stamp():
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ") + "-" + uuid.uuid4().hex[:8]


def read(path):
    require(not path.is_symlink() and path.is_file(), f"Missing or unsafe evidence: {path}")
    data = json.loads(path.read_text(encoding="utf-8"))
    require(isinstance(data, dict), f"Invalid record: {path}")
    return data


def save(path, record):
    """Publish a new receipt atomically; a stale temporary file is never evidence."""
    path.parent.mkdir(parents=True, exist_ok=True)
    require(not path.exists(), f"Refusing to replace {path}")
    temp = path.with_name("." + stamp() + ".tmp")
    with temp.open("x", encoding="utf-8") as f:
        json.dump(record, f, indent=2, ensure_ascii=False, allow_nan=False)
        f.write("\n")
    temp.rename(path)


def sha(path):
    require(path.is_file() and not path.is_symlink() and not audit.private_key_path(path),
            f"Missing or unsafe input: {path}")
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def files(base, folder):
    """Only stable, public campaign artifacts. No locks, temporary files or key stores."""
    result = {}
    for p in sorted(folder.rglob("*")):
        require(not p.is_symlink(), f"Symbolic link in evidence: {p}")
        if (not p.is_file() or p.suffix not in {".json", ".jsonl", ".csv", ".txt", ".log", ".tsv"}
                or p.name.startswith(".") or ".tmp." in p.name or "harness_certs" in p.parts
                or re.search(r"secret|credential|private.key|token|password", p.name, re.I)):
            continue
        result[str(p.relative_to(base))] = sha(p)
    return result


def components():
    paths = {"scripts/lib/evaluation_pipeline.py", "scripts/lib/experiment_host_audit.py", "scripts/lib/historical_evidence.py",
             "scripts/lib/preflight_host.sh", "scripts/lib/run_campaign.sh", "scripts/evaluate.sh",
             "analysis/validate_integrated_band_profile.py", "analysis/provisioning_selection.py",
             "analysis/statistics.py", "domain/band_profile.py", "requirements.txt",
             "benchmarks/requirements.txt", *(f"analysis/{name}.py" for name in ANALYSES)}
    paths.update(str(p.relative_to(ROOT)) for p in (ROOT / "tests").glob("*.py"))
    for stage, names in audit.PLAN_SCRIPTS.items():
        paths.update("benchmarks/load/" + n if stage == BAND else n for n in names)
    return {name: sha(ROOT / name) for name in sorted(paths)}


def output_root(raw):
    require(raw, "Set OUT_ROOT to a dedicated campaign directory")
    root = Path(raw).expanduser().absolute()
    require(root == root.resolve() and root != ROOT and root not in ROOT.parents
            and not root.is_relative_to(HISTORY.resolve())
            and (not root.is_relative_to(ROOT / "evidence") or
                 (ROOT / "evidence/runs") in root.parents),
            "Use a dedicated, non-symlink OUT_ROOT outside published evidence")
    return root


def git(*args):
    return subprocess.check_output(["git", *args], cwd=ROOT, text=True).strip()


def live_commit(expected=None):
    require(git("branch", "--show-current") == "main", "Definitive campaign requires main")
    commit = git("rev-parse", "HEAD")
    require(re.fullmatch("[0-9a-f]{40,64}", commit) and expected in (None, commit),
            "Commit differs from the original campaign")
    require(not git("status", "--porcelain", "--untracked-files=no"),
            "Commit or resolve tracked changes before running")
    return commit


def environment(root, image, commit):
    require(re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._:/-]*", image) and "://" not in image,
            "Use a local IMAGE_TAG without credentials")
    certs = Path(os.environ.get("CERTS_DIR") or ROOT / "certs/harness").expanduser().resolve()
    require(not certs.is_relative_to(root) and not root.is_relative_to(certs),
            "Keep CERTS_DIR separate from OUT_ROOT")
    # The historical runner interpolates these paths in Python here-documents.
    for path in (root, ROOT, certs):
        require(not any(c in str(path) for c in "'\"\\\n\r"), "Unsupported campaign path")
    env = {k: v for k, v in os.environ.items() if not k.startswith(
        ("P4_", "K3_", "K5_", "COLOCATED_", "SAS_", "PERSISTENT_MTLS_")) and k not in
        ("DATABASE_URL", "RECOVERY_CYCLES", "RECOVER_IMAGE_MISMATCH", "PYTHONPATH",
         "BASH_ENV", "ENV", "RESUME", "PREPARE_ONLY")}
    env.update(FIXED, OUT_ROOT=str(root), CERTS_DIR=str(certs), HARNESS_CERTS_DIR=str(certs),
               SAS_EVALUATION_PIPELINE="1", MANIFEST_DIR=str(root / "meta/preflight"),
               IMAGE_TAG=image, SAS_RECOVERY_IMAGE=image, HOST_COMMIT=commit,
               PY=sys.executable, PYTHONDONTWRITEBYTECODE="1", WAIT_FOR_STABILITY="0")
    return env


@contextmanager
def exclusive(root, create):
    """One host-wide lease plus a directory lease, also inherited by command leaders."""
    fds = []
    try:
        for path in (HOST_LOCK, root):
            if path == root and create:
                root.mkdir(parents=True, exist_ok=True)
            fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW |
                         (os.O_DIRECTORY if path == root else os.O_CREAT), 0o644)
            fds.append(fd)
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as exc:
                raise ValueError("Another evaluation pipeline owns the host or OUT_ROOT") from exc
        require(not any(p.is_symlink() for p in root.rglob("*")), "Symlink in campaign tree")
        yield tuple(fds)
    finally:
        for fd in reversed(fds):
            os.close(fd)


def suite_passed(result):
    modules = {name.split(".")[1] for name in result["executed"]
               if name.startswith("tests.test_")}
    return (result["count"] == len(result["executed"]) > 0
            and all("test_" + name in modules for name in REQUIRED)
            and not any(result[k] for k in ("errors", "failures", "unexpected_successes"))
            and all(name.startswith("tests.test_winnforum_evidence_parse.")
                    and reason == "local WInnForum evidence logs not present (gitignored)"
                    for name, reason in result["skips"]))


def discover(output):
    """Isolated child. Discover once, including the historical security subset."""
    class Result(unittest.TextTestResult):
        def startTest(self, test):
            executed.append(test.id())
            super().startTest(test)

    executed = []
    suite = unittest.defaultTestLoader.discover("tests", top_level_dir=".")
    result = unittest.TextTestRunner(verbosity=2, resultclass=Result).run(suite)
    report = dict(count=result.testsRun, executed=executed,
                  errors=[t.id() for t, _ in result.errors],
                  failures=[t.id() for t, _ in result.failures],
                  unexpected_successes=[t.id() for t in result.unexpectedSuccesses],
                  skips=[(t.id(), reason) for t, reason in result.skipped])
    save(Path(output), report)
    return 0 if result.wasSuccessful() and suite_passed(report) else 1


def protocol(root, identity):
    data = read(root / PROTOCOL)
    pre = read(root / "meta/preflight_snapshot.json")
    require(data["campaign_id"] == "sas_agent_evaluation" and data["smoke"] == 0
            and data["seed"] == 42 and data["branch"] == identity["branch"] == "main"
            and data["host_commit"] == identity["commit"] == pre["host_commit"]
            and data["image_tag"] == identity["image_tag"] and pre["gate_admit"] is True
            and data["image_id"] == pre["image_id"] == identity["image_id"]
            and re.fullmatch(r"sha256:[0-9a-f]{64}", data["image_id"])
            and Path(data["out_root"]) == root, "Incompatible preflight or frozen protocol")
    matches = data["agent_image_file_match"]
    require(set(matches) == {"main.py", "database.py", "services/heartbeat_service.py",
                             "services/mtls_auth.py"} and all(
        m["match"] is True and m["image"] == m["host"] == data["script_sha256"][rel]
        for rel, m in matches.items()), "Missing or inconsistent agent/image comparison")
    for rel, expected in data["script_sha256"].items():
        require((ROOT / rel).resolve().is_relative_to(ROOT), "Invalid protocol source")
        if expected is not None or (ROOT / rel).exists():
            require(sha(ROOT / rel) == expected, f"Frozen source changed: {rel}")
    return data


def load_plan(root, stage):
    from benchmarks.load import provisioning_validation as pv
    from benchmarks.load.integrated_band_profile_plan import canonical_hash

    frozen = read(root / audit.PLAN_PATHS[stage])
    if stage == BAND:
        plan = frozen["plan"]
        actual = canonical_hash(plan)
    else:
        plan = {k: v for k, v in frozen.items() if k not in ("created_utc", "plan_sha256")}
        actual = pv.digest(plan)
    require(actual == frozen["plan_sha256"], f"Plan hash mismatch: {stage}")
    return {**plan, "plan_sha256": actual}


def check_design(root, stage, plan, proto):
    """Use producer definitions for randomized order, populations, profiles and scripts."""
    from benchmarks.load import provisioning_validation as pv

    slots = plan["schedule"]
    require(len(slots) == DESIGN[stage]["count"], f"Unexpected slot count: {stage}")
    if stage == BAND:
        from benchmarks.load import integrated_band_profile_bench as band
        config = dict(band.default_config(), image=proto["image_tag"], seed=42)
        _, expected = band.make_plan(config)
        ok = (plan["plan_sha256"] == band.canonical_hash(expected)
              and config["populations"] == DESIGN[BAND]["populations"]
              and config["conditions"] == DESIGN[BAND]["conditions"]
              and config["repeats"] == 5 and config["seed"] == 42)
    elif stage == PROV:
        expected = pv.build_plan(204242, proto["image_id"])
        ok = (pv.digest(expected) == plan["plan_sha256"] and plan["calibration"]["selected_k"] == 3
              and plan["scenario"] == "A" and plan["total_devices"] == 1500
              and plan["k_values"] == [1, 3, 5] and plan["repeats"] == 20
              and all(proto["params"]["P4"][k] == v for k, v in pv.LIMITS.items()))
    elif stage == REV:
        from benchmarks.load import persistent_mtls_revocation_bench as rev
        expected = rev.build_plan(argparse.Namespace(repetitions=10, scenarios=["A", "B", "C"],
                                                     pal_wait_sec=10.0, image_id=proto["image_id"]))
        ok = pv.digest(expected) == plan["plan_sha256"] and plan["commit"] == proto["host_commit"]
    else:
        from benchmarks.load import readiness_polling_sensitivity as poll
        poll.check_hashes(proto, plan)
        ok = (plan["protocol_sha256"] == sha(root / PROTOCOL)
              and plan["seed"] == 304242 and poll.BLOCKS == 20 and poll.WAITS == (10, 50)
              and list(poll.PROFILES) == DESIGN[POLL]["profiles"]
              and plan["image_id"] == proto["image_id"] and plan["commit"] == proto["host_commit"]
              and all(plan[k] == v for k, v in poll.design().items()))
        # A readiness polling plan without its initial manifest and CSV headers cannot be resumed.
        _, _, attempts, _ = poll.verify(root / DIRS[POLL])
        require(not attempts, "Polling measurements exist before preparation")
    require(ok, f"Unexpected definitive design or provenance: {stage}")


def marker(root, name):
    return root / "meta/stages" / f"STAGE_{name}_DONE"


def resume_environment(stage, folder):
    # The integrated BandProfile runner detects attempt_* itself. Readiness polling creates its manifest even in prepare-only.
    resume = stage == POLL or (stage in (PROV, REV) and (folder / "attempts").exists())
    return {"RESUME": "1" if resume else "0", "PREPARE_ONLY": "0"}


def slot(stage, row):
    if stage == BAND:
        return row["repeat"], row["condition"]
    return row["key" if stage == REV else "deployment_id"]


def progress(stage, plan, attempts, retained, complete):
    outcomes = [a.get("classification") or a.get("outcome") or a.get("status")
                for a in retained.values()]
    inconclusive = sum(o in ("inconclusive", "completed_missing_measurements") for o in outcomes)
    findings = sum(o not in ("success", "completed", "expected_behavior") for o in outcomes)
    durations = []
    for a in retained.values():
        duration = a.get("duration_s", a.get("duration_sec"))
        start = a.get("started_utc") or a.get("timestamp_utc")
        if duration is None and start and a.get("finished_utc"):
            duration = (datetime.fromisoformat(a["finished_utc"]) -
                        datetime.fromisoformat(start)).total_seconds()
        if duration and duration > 0:
            durations.append(duration)
    total = len(plan["schedule"])
    pending = total - len(retained)
    open_slots = {slot(stage, a): a for a in attempts if slot(stage, a) not in retained}
    unresolved = sum(a.get("outcome") == "unresolved" or a.get("status") == "running"
                     or a.get("image_verification_status") == "mismatch" for a in open_slots.values())
    return dict(planned=total, retained=len(retained), pending=pending, attempts=len(attempts),
                recoverable=len(open_slots) - unresolved, unresolved=unresolved,
                failures=findings - inconclusive, inconclusive=inconclusive,
                eta_seconds=round(sum(durations) / len(durations) * pending)
                if len(durations) >= 3 and pending else None,
                scientific_outcome="findings" if findings else "no_findings" if complete else "pending",
                state=("completed_with_findings" if findings else "completed") if complete
                else "incomplete" if attempts else "prepared")


def band_history(folder, plan, identity, strict, pending=None):
    # Never use attempt_history here: it can finalize unfinished runs on disk.
    from benchmarks.load.integrated_band_profile_evidence import resume_eligible
    from benchmarks.load.integrated_band_profile_plan import canonical_hash

    attempts, retained = [], {}
    latest = folder / "latest_attempt.json"
    pointer_data = read(latest) if latest.exists() or latest.is_symlink() else None
    pointer = pointer_data["attempt"] if pointer_data is not None else None
    dirs = sorted(folder.glob("attempt_*"))
    require(not pointer or pointer in {p.name for p in dirs}, "Dangling integrated attempt")
    manifest = {}
    for path in dirs:
        manifest = read(path / "manifest.json")
        require(manifest["plan_sha256"] == plan["plan_sha256"], "Foreign integrated attempt")
        if strict:
            require(canonical_hash(read(path / "plan.json")) == plan["plan_sha256"],
                    "Integrated attempt plan changed")
            require(manifest["schedule"] == plan["schedule"]
                    and manifest["configuration"] == plan["configuration"]
                    and manifest["profiles"] == plan["profiles"], "Integrated manifest changed")
            if "image" in manifest or manifest.get("runs"):
                require(manifest["image"]["id"] == identity["image_id"]
                        and manifest["commit"] == identity["commit"], "Integrated provenance mismatch")
        order = [slot(BAND, item) for item in plan["schedule"] if slot(BAND, item) not in retained]
        # attempt_history uses directory names, not the randomized treatment order.
        starts = []
        for directory in sorted((path / "runs").glob("*")):
            if strict:
                started = read(directory / "started.json")
                starts.append((started["start"]["monotonic_s"], slot(BAND, started)))
                require(started["plan_sha256"] == plan["plan_sha256"]
                        and started["image_id"] == identity["image_id"]
                        and started["commit"] == identity["commit"], "Foreign integrated start")
            if not (directory / "run.json").exists():
                require((directory / "started.json").is_file(), "Unidentified integrated run")
                require(path == dirs[-1] and manifest.get("status") not in
                        ("completed", "completed_with_violations"), "Lost integrated record")
                continue  # only the native collector can recover an unfinished run
            row = read(directory / "run.json")
            if strict:
                sums = read(directory / "checksums.json")
                require("run.json" in sums and all((directory / k).resolve().is_relative_to(directory)
                        and sha(directory / k) == v for k, v in sums.items()),
                        f"Integrated checksum mismatch: {directory}")
                require(started["run_id"] == row["run_id"] and slot(BAND, started) == slot(BAND, row)
                        and Path(row["directory"]) == directory, "Integrated run identity changed")
            key = slot(BAND, row)
            require(key not in retained, f"Repeated integrated observation: {key}")
            attempts.append(row)
            if not resume_eligible(row):
                retained[key] = row
        if strict:
            require([key for _, key in sorted(starts)] == order[:len(starts)],
                    "Integrated treatment order changed")
    done = manifest.get("status") in ("completed", "completed_with_violations")
    if strict and done:
        from analysis.validate_integrated_band_profile import validate
        from benchmarks.load.integrated_band_profile_bench import run_row
        from benchmarks.load.integrated_band_profile_evidence import compare_runs
        from benchmarks.load.provisioning_validation import csv_value
        final = dirs[-1]
        require(not manifest.get("cleanup_errors") and not manifest.get("history_error"),
                "Unresolved integrated attempt")
        completed = [p for p in dirs if read(p / "manifest.json").get("status") in
                     ("completed", "completed_with_violations")]
        require(completed == [final], "Ambiguous integrated attempts: manual review required")
        if pointer_data is not None:
            require(isinstance(pointer, str) and pointer in {p.name for p in dirs},
                    "Ambiguous integrated attempt pointer: manual review required")
            selected = folder / pointer
            require(pointer_data.get("manifest") == str(selected / "manifest.json")
                    and pointer_data.get("status") == read(selected / "manifest.json").get("status"),
                    "Inconsistent integrated attempt pointer: manual review required")
        if pointer != final.name:
            require(pending is not None,
                    "Unresolved integrated attempt: resume to recover derived artifacts "
                    "or review certified evidence manually")
            pending["latest_attempt.json"] = {
                "attempt": final.name,
                "manifest": str(final / "manifest.json"),
                "status": manifest["status"],
            }
        observations = [retained[slot(BAND, s)] for s in plan["schedule"]]
        require(manifest["runs"] == [run_row(r) for r in observations],
                "Integrated manifest does not match retained observations")
        require([r["run_id"] for r in manifest["attempt_history"]] ==
                [r["run_id"] for r in attempts], "Integrated attempt history changed")
        report = validate(final)
        require(report["integrity"] == "pass", f"Integrated integrity: {report['errors']}")
        for name, rows in (("runs.csv", manifest["runs"]), ("comparison.csv", compare_runs(observations)),
                           ("attempt_history.csv", manifest["attempt_history"])):
            path = final / name
            # The collector publishes its final manifest before rewriting these two CSVs.
            recoverable = (pending is not None and "latest_attempt.json" in pending
                           and name in ("runs.csv", "comparison.csv"))
            try:
                with path.open(encoding="utf-8", newline="") as f:
                    matches = bool(rows) and list(csv.DictReader(f, strict=True)) == [
                        {k: csv_value(v) for k, v in r.items()} for r in rows]
            except (FileNotFoundError, UnicodeDecodeError, csv.Error):
                if not recoverable:
                    raise
                matches = False
            if not matches and recoverable and rows:
                pending[name] = rows
            else:
                require(matches, f"Changed integrated {name}")
        validation = folder / "validation_latest.json"
        if pending is None:
            require(read(validation) == report,
                    "Inconsistent integrated validation report: manual review required")
        else:
            needs_validation = False
            if not validation.exists() and not validation.is_symlink():
                needs_validation = True
            else:
                require(validation.is_file() and not validation.is_symlink(),
                        "Unsafe integrated validation report: manual review required")
                try:
                    previous = json.loads(validation.read_text(encoding="utf-8"))
                except (UnicodeDecodeError, json.JSONDecodeError):
                    # The historical runner redirected output directly into this file.
                    needs_validation = True
                else:
                    if previous != report:
                        require(isinstance(previous, dict) and previous.get("attempt") in
                                {str(p.resolve()) for p in dirs[:-1]},
                                "Inconsistent integrated validation report: manual review required")
                        needs_validation = True
            if needs_validation:
                pending["validation_latest.json"] = report
    return attempts, retained, done


def inspect_stage(root, stage, plan, identity, *, strict=True, recovery=False, pending=None):
    """Read collector records, using their own retention and offline validation rules."""
    folder = root / DIRS[stage]
    image = identity["image_id"]
    if stage == BAND:
        attempts, retained, done = band_history(folder, plan, identity, strict, pending)
    elif stage == PROV:
        from benchmarks.load import provisioning_validation as pv
        attempts = pv.load_attempts(folder)
        path = folder / "container_concurrency_manifest.json"
        manifest = read(path) if path.exists() else {}
        done = manifest.get("status") == "completed"
        retained = (pv.verify_evidence(folder, plan, require_complete=done, frozen_image=image)
                    if strict else pv.retained_runs(plan, attempts))
        bad = [k for k, a in retained.items() if pv.image_mismatch(a)]
        if strict:
            require(not bad or recovery, "Image mismatch: review and explicitly justify recovery")
            require(not recovery or bad, "No provisioning image mismatch to recover")
            if done:
                from analysis.provisioning_uncertainty import verify_grant_evidence
                require(manifest["retained_deployments"] == len(retained)
                        and manifest["attempt_count"] == len(attempts), "Provisioning counts differ")
                verify_grant_evidence(folder, plan, completed=True)
        for k in bad:
            del retained[k]
    elif stage == REV:
        from benchmarks.load import persistent_mtls_revocation_bench as rev
        pairs = rev.load_attempts(folder)
        attempts = [a for _, a in pairs]
        retained = rev.retained_attempts(pairs)
        if not strict:
            retained = {k: a for k, a in retained.items() if a.get("status") != "running"}
        path = folder / "manifest.json"
        manifest = read(path) if path.exists() else {}
        done = manifest.get("status") == "completed"
        if strict:
            require(not attempts or manifest, "Missing revocation manifest")
            require(not any(a.get("analysis_error") for a in attempts),
                    "Revocation evidence requires manual review")
            if done:
                rev.verify_complete(folder, {k: v for k, v in plan.items() if k != "plan_sha256"})
                require(manifest["retained_runs"] == len(retained)
                        and manifest["attempt_count"] == len(attempts), "Revocation count differs")
            elif "attempt_history" in manifest:
                history = manifest["attempt_history"]
                require(rev.attempt_history(pairs)[:len(history)] == history,
                        "Revocation history changed")
    else:
        from benchmarks.load import readiness_polling_sensitivity as poll
        if strict:
            _, manifest, attempts, _ = poll.verify(folder)
            require(not manifest["unverified_runs"], "Unverified polling image or configuration")
        else:
            manifest = read(folder / "manifest.json")
            attempts = poll.pv.load_attempts(folder)
        retained = {slot(stage, a): a for a in attempts
                    if a["outcome"] != "unresolved" and poll.retained(a)}
        done = manifest["collection_complete"]
        if strict and done:
            require(not any(a.get("secondary_errors") for a in attempts),
                    "Unresolved polling errors")

    if strict:
        if stage in (PROV, REV) and manifest:
            require(manifest["plan_sha256"] == plan["plan_sha256"]
                    and manifest["image"]["id"] == image
                    and manifest["git"]["commit"] == identity["commit"],
                    f"{stage}: foreign execution manifest")
        schedule = plan["schedule"]
        seen = set()
        index = 0
        for a in attempts:
            rid = a["run_id"]
            require(rid and rid not in seen and a["plan_sha256"] == plan["plan_sha256"],
                    f"{stage}: duplicate run or foreign plan")
            seen.add(rid)
            if stage == BAND:
                planned = next((s for s in schedule if slot(stage, a) == slot(stage, s)), None)
                require(planned, "Unknown integrated treatment")
            else:
                require(index < len(schedule) and slot(stage, a) == slot(stage, schedule[index]),
                        f"{stage}: attempt outside the frozen sequence")
                planned = schedule[index]
            if stage != POLL:
                require(a["commit"] == identity["commit"] and
                        a["expected_image_id" if stage == PROV else "image_id"] == image,
                        f"{stage}: attempt commit/image mismatch")
            if stage in (BAND, REV):
                require(all(a[k] == v for k, v in planned.items()),
                        f"{stage}: changed treatment")
            index += int(retained.get(slot(stage, a), {}).get("run_id") == rid)
        require(not done or index == len(schedule) == len(retained), f"Incomplete {stage}")
        require(done or not marker(root, stage).exists(), f"{stage}: DONE without evidence")
    require(not done or len(retained) == len(plan["schedule"]), f"Invalid final count: {stage}")
    result = progress(stage, plan, attempts, retained, done)
    result.update(integrity="verified" if strict and done else "not_certified",
                  analysis_eligible=bool(strict and done))
    return result


def check_admission(root, receipt, identity, target=None):
    folder = root / receipt["directory"]
    require(folder.parent == root / "00_host_audit" and
            sha(folder / "artifacts_sha256.json") == receipt["sha256"], "Invalid audit receipt")
    hashes = read(folder / "artifacts_sha256.json")["artifacts_sha256"]
    require({"readiness.json", "host_snapshot.json"} <= hashes.keys()
            and all(Path(k).name == k and sha(folder / k) == v for k, v in hashes.items()),
            "Host audit artifacts changed")
    ready = read(folder / "readiness.json")
    snapshot = read(folder / "host_snapshot.json")
    source = ready["provenance"]
    require(ready["admitted"] is True and source["mode"] == "host_ready"
            and source["commit"] == identity["commit"] and source["branch"] == "main"
            and snapshot["docker"]["daemon_local"] is True
            and snapshot["docker"]["image_id"] == identity["image_id"]
            and snapshot["docker"]["image_tag"] == identity["image_tag"],
            "Host admission or image mismatch")
    if target:
        sources = source["frozen_sources_sha256"].values()
        require(source["target"] == target and ready["frozen_protocol"]["status"] == "verified"
                and ready["frozen_protocol"]["target_plan_required"]
                and all(sha(root / rel) in sources for rel in (PROTOCOL, *audit.PLAN_PATHS.values()))
                and ready["campaign_dependencies"]["phase"] == "definitive",
                f"Missing definitive admission: {target}")
    else:
        packages = snapshot["python"]["packages"]
        for package in ("httpx", "psutil", "fastapi", "sqlalchemy", "uvicorn", "cryptography"):
            require(packages.get(package), f"Missing {package}: check PY and project requirements")
        for name in audit.CERTIFICATE_REQUIREMENTS[POLL]["execution"]:
            require(snapshot["certificates"]["files"][name]["readable"],
                    f"Check CERTS_DIR: missing or unreadable {name}")


class Stopped(KeyboardInterrupt):
    def __init__(self, signum):
        self.signum = signum


def interrupt(signum, frame):
    raise Stopped(signum)


def stop_group(process, signum):
    """Give collectors time to persist attempts and release their own resources."""
    deadline = time.monotonic() + 120
    try:
        os.killpg(process.pid, signum)
        while time.monotonic() < deadline:
            process.poll()
            os.killpg(process.pid, 0)
            time.sleep(0.2)
        os.killpg(process.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    finally:
        process.wait()


class Campaign:
    def __init__(self, root, fds=()):
        self.root = root
        self.meta = root / "meta"
        self.fds = fds
        self.identity = {}
        self.plans = {}
        self.env = os.environ.copy()
        self.step = "start"

    def event(self, state, **details):
        save(self.meta / "events" / (stamp() + ".json"),
             dict(utc=audit.utc(), step=self.step, state=state, **details))

    def command(self, step, args, *, stdout_path=None, **options):
        self.step = step
        log = self.root / "logs" / f"{stamp()}-{step}.log"
        log.parent.mkdir(exist_ok=True)
        record = dict(command=args, log=str(log.relative_to(self.root)), started_utc=audit.utc(),
                      commit=self.identity["commit"])
        self.event("running", **record)
        print(f"{step}: {log}", flush=True)
        start = time.monotonic()
        with ExitStack() as stack:
            output = stack.enter_context(log.open("x", encoding="utf-8"))
            stdout = output
            stderr = subprocess.STDOUT
            if stdout_path is not None:
                stdout = stack.enter_context(Path(stdout_path).open("x", encoding="utf-8"))
                stderr = output
            process = subprocess.Popen(args, cwd=ROOT, env={**self.env, **options},
                                       stdout=stdout, stderr=stderr,
                                       start_new_session=True, pass_fds=self.fds)
            try:
                code = process.wait()
            except Stopped as exc:
                stop_group(process, exc.signum)
                self.event("interrupted", **record, exit_code=process.returncode,
                           duration_s=time.monotonic() - start)
                raise
        record.update(finished_utc=audit.utc(), duration_s=time.monotonic() - start,
                      exit_code=code, log_sha256=sha(log))
        self.event("completed" if code == 0 else "blocked", **record)
        if code:
            raise subprocess.CalledProcessError(code, args)
        return record

    def online(self):
        ident = self.identity
        live_commit(ident["commit"])
        require(os.environ.get("IMAGE_TAG", ident["image_tag"]) == ident["image_tag"],
                "Use the original IMAGE_TAG")
        self.env = environment(self.root, ident["image_tag"], ident["commit"])
        if (self.root / PROTOCOL).exists():
            require(self.env["CERTS_DIR"] == read(self.root / PROTOCOL)["certs_dir"],
                    "Use the certificate directory recorded in the frozen protocol")

    def admit(self, target=None, *, tests=False):
        self.online()
        folder = self.root / "00_host_audit"
        before = set(folder.glob("*"))
        args = [EVALUATE, "host_ready", "--target", target or POLL]
        if target:
            args.append("--require-target-plan")
        if tests:
            args.extend(["--require-frozen", "--port", "19991"])
        self.command("ready-" + (target or ("tests" if tests else "prepare")), args,
                     WAIT_FOR_STABILITY=os.environ.get("WAIT_FOR_STABILITY", "1"))
        created = set(folder.glob("*")) - before
        require(len(created) == 1, "Cannot identify the host admission artifact")
        path = created.pop()
        receipt = dict(directory=str(path.relative_to(self.root)),
                       sha256=sha(path / "artifacts_sha256.json"))
        if "image_id" not in self.identity:
            self.identity["image_id"] = read(path / "host_snapshot.json")["docker"]["image_id"]
        check_admission(self.root, receipt, self.identity, target)
        return receipt

    def begin(self):
        require(all(p.name == "00_host_audit" and p.is_dir() for p in self.root.iterdir()),
                "OUT_ROOT already in use: choose a new directory or explicitly resume")
        commit = live_commit()
        tag = os.environ.get("IMAGE_TAG") or "sas-agent:evaluation"
        self.env = environment(self.root, tag, commit)
        # Establish a recoverable identity before starting prerequisite checks.
        self.identity = dict(id=self.root.name, started_utc=audit.utc(), version=VERSION,
                             branch="main", commit=commit, image_tag=tag,
                             design=DESIGN, paths=DIRS, components=components())
        save(self.meta / "campaign.json", self.identity)

    def open(self):
        self.identity = read(self.meta / "campaign.json")
        require(self.identity["id"] == self.root.name and self.identity["design"] == DESIGN
                and self.identity["version"] == VERSION and self.identity["paths"] == DIRS
                and self.identity["components"] == components(),
                "Campaign identity or component hashes changed; use matching sources")

    def prepare(self):
        self.online()
        require(not self.started(), "Cannot prepare plans after collection started")
        self.command("host_audit", [EVALUATE, "host_audit"])
        image = self.meta / "image.json"
        if image.exists():
            self.identity.update(read(image))
        admission = self.admit()
        if not image.exists():
            save(image, {"image_id": self.identity["image_id"]})
        if not marker(self.root, "preflight").exists():
            self.command("preflight", [EVALUATE, "preflight"])
        pre = read(self.meta / "preflight_snapshot.json")
        require(pre["gate_admit"] and pre["image_id"] == self.identity["image_id"]
                and pre["host_commit"] == self.identity["commit"], "Preflight mismatch")
        if not (self.root / PROTOCOL).exists():
            self.command("freeze", [EVALUATE, "freeze"])
        proto = protocol(self.root, self.identity)
        require(marker(self.root, "freeze").exists(), "Interrupted freeze: review before proceeding")
        for stage, rel in audit.PLAN_PATHS.items():
            self.step = "prepare-" + stage
            if not (self.root / rel).exists():
                self.online()
                self.command(self.step, [EVALUATE, stage], PREPARE_ONLY="1", RESUME="0")
            check_design(self.root, stage, load_plan(self.root, stage), proto)
        self.online()
        self.command("verify-freeze", [EVALUATE, "host_ready", "--require-frozen"],
                     WAIT_FOR_STABILITY=os.environ.get("WAIT_FOR_STABILITY", "1"))
        self.step = "prepare"
        save(self.meta / "prepared.json", dict(admission=admission, utc=audit.utc(),
                                               sha256=self.frozen_files()))
        self.event("prepared")

    def frozen_files(self):
        paths = ["meta/campaign.json", "meta/image.json", "meta/preflight_snapshot.json",
                 PROTOCOL, *audit.PLAN_PATHS.values()]
        return {p: sha(self.root / p) for p in paths}

    def frozen(self):
        self.identity.update(read(self.meta / "image.json"))
        receipt = read(self.meta / "prepared.json")
        require(self.frozen_files() == receipt["sha256"], "Campaign or frozen plans changed")
        protocol(self.root, self.identity)
        check_admission(self.root, receipt["admission"], self.identity)
        self.plans = {name: load_plan(self.root, name) for name in DESIGN}
        for name, plan in self.plans.items():
            require(len(plan["schedule"]) == DESIGN[name]["count"], f"Schedule changed: {name}")

    def started(self):
        return (any((self.meta / "admissions").glob("*/*.json"))
                or any(marker(self.root, name).exists() or
                       (self.root / folder / "attempts").exists() or
                       any((self.root / folder).glob("attempt_*"))
                       for name, folder in DIRS.items()))

    def tests(self):
        require(not self.started(), "Test approval is immutable after collection starts")
        previous = sorted((self.root / "01_tests").glob("*"))
        if previous and (previous[-1] / "approval.json").exists():
            self.approved()
            print("Existing mandatory test approval verified")
            return
        admission = self.admit(tests=True)
        # The existing HTTP recovery smoke uses a fixed name, even for stopped containers.
        names = subprocess.check_output(["docker", "ps", "-a", "--format", "{{.Names}}"],
                                        text=True, env=self.env)
        require("sas-http-sqlite-recovery-smoke" not in names.splitlines(),
                "Recovery smoke name occupied; resolve ownership manually")
        folder = self.root / "01_tests" / stamp()
        folder.mkdir(parents=True)
        output = folder / "result.json"
        cmd = [sys.executable, "-B", "-c",
               "import sys; from scripts.lib.evaluation_pipeline import discover; "
               "sys.exit(discover(sys.argv[1]))", str(output)]
        record = self.command("tests", cmd)
        require(suite_passed(read(output)), "Required tests failed, missing or skipped")
        save(folder / "approval.json", dict(record, admission=admission, sha256=sha(output),
                                             prepared=sha(self.meta / "prepared.json")))

    def approved(self):
        folders = sorted((self.root / "01_tests").glob("*"))
        require(folders, "Run pipeline tests before collection")
        path = folders[-1] / "approval.json"
        require(path.is_file(), "Last suite not approved: inspect the log and rerun pipeline tests")
        report = read(path)
        output = path.parent / "result.json"
        require(report["commit"] == self.identity["commit"] and report["exit_code"] == 0
                and report["prepared"] == sha(self.meta / "prepared.json")
                and report["sha256"] == sha(output) and suite_passed(read(output))
                and report["log_sha256"] == sha(self.root / report["log"]),
                "Missing or invalid mandatory test approval")
        check_admission(self.root, report["admission"], self.identity)
        return sha(path)

    def recover_band(self, pending):
        """Republish only derived artifacts of a completed, uncertified integrated collection."""
        from benchmarks.load.integrated_band_profile_bench import RUN_FIELDS
        from benchmarks.load.integrated_band_profile_evidence import write_csv

        folder = self.root / DIRS[BAND]
        checkpoint = self.meta / "collected" / f"{BAND}.json"
        require(not checkpoint.exists() and not marker(self.root, BAND).exists(),
                "Certified integrated artifacts differ: manual review required")
        final = sorted(folder.glob("attempt_*"))[-1]
        targets = {
            "runs.csv": final / "runs.csv",
            "comparison.csv": final / "comparison.csv",
            "latest_attempt.json": folder / "latest_attempt.json",
            "validation_latest.json": folder / "validation_latest.json",
        }
        lock = folder / ".integrated.lock"
        with ExitStack() as stack:
            if lock.exists() or lock.is_symlink():
                fd = os.open(lock, os.O_RDONLY | os.O_NOFOLLOW)
                stack.callback(os.close, fd)
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError as exc:
                    raise ValueError("Another integrated collector is using the campaign") from exc

            before = files(self.root, folder)
            changed = {str(targets[name].relative_to(self.root)) for name in pending}
            self.step = "recover-" + BAND
            diagnostic = self.meta / "recovery" / stamp()
            diagnostic.mkdir(parents=True)
            report_path = diagnostic / "validation.json"
            previous_env = self.env
            try:
                self.env = environment(self.root, self.identity["image_tag"], self.identity["commit"])
                self.command("validate-integrated", [sys.executable, "-B",
                             "analysis/validate_integrated_band_profile.py", str(final)],
                             stdout_path=report_path)
            finally:
                self.env = previous_env
            report = read(report_path)
            require(report.get("integrity") == "pass" and report.get("attempt") == str(final.resolve()),
                    "Integrated validation failed: manual review required")
            checked = {}
            inspect_stage(self.root, BAND, self.plans[BAND], self.identity, pending=checked)
            require(checked == pending and files(self.root, folder) == before,
                    "Integrated evidence changed during recovery: manual review required")

            preserved = []
            for name, path in targets.items():
                if name not in pending:
                    continue
                temp = path.with_name("." + stamp() + ".tmp")
                if name.endswith(".csv"):
                    write_csv(temp, pending[name], RUN_FIELDS if name == "runs.csv" else None)
                else:
                    value = report if name == "validation_latest.json" else pending[name]
                    with temp.open("x", encoding="utf-8") as f:
                        json.dump(value, f, indent=2, ensure_ascii=False)
                        f.write("\n")
                if path.exists():
                    backup = diagnostic / ("previous-" + name)
                    with backup.open("xb") as f:
                        f.write(path.read_bytes())
                    preserved.append(str(backup.relative_to(self.root)))
                require(not checkpoint.exists(),
                        "Certified integrated artifacts differ: manual review required")
                os.replace(temp, path)

            after = files(self.root, folder)
            require({k: v for k, v in before.items() if k not in changed} ==
                    {k: v for k, v in after.items() if k not in changed},
                    "Integrated evidence changed during recovery: manual review required")
            self.step = "recover-" + BAND
            self.event("derived_artifacts_recovered", attempt=final.name,
                       artifacts=sorted(changed), preserved=preserved,
                       integrity=report["integrity"],
                       functional_outcome=report["functional_outcome"])

    def inspect(self, stage, approval, *, recovery=False):
        self.step = "verify-" + stage
        folder = self.root / DIRS[stage]
        admissions = self.meta / "admissions" / stage
        for path in sorted(admissions.glob("*.json")):
            record = read(path)
            require(record["approval"] == approval, f"{stage}: test approval changed")
            check_admission(self.root, record, self.identity, stage)
        checkpoint = self.meta / "collected" / f"{stage}.json"
        pending = {}
        if stage == BAND and not checkpoint.exists() and not marker(self.root, BAND).exists():
            summary = inspect_stage(self.root, stage, self.plans[stage], self.identity,
                                    recovery=recovery, pending=pending)
        else:
            summary = inspect_stage(self.root, stage, self.plans[stage], self.identity,
                                    recovery=recovery)
        if summary["attempts"] or summary["analysis_eligible"]:
            require(any(admissions.glob("*.json")), f"{stage}: missing prior host admission")
        if pending:
            require(summary["analysis_eligible"], "Integrated collection is incomplete")
            self.recover_band(pending)
            summary = inspect_stage(self.root, stage, self.plans[stage], self.identity,
                                    recovery=recovery)
        if checkpoint.exists() or summary["analysis_eligible"]:
            require(summary["analysis_eligible"], f"Previously complete evidence lost: {stage}")
            current = dict(summary=summary, artifacts=files(self.root, folder),
                           admissions=files(self.root, admissions))
            if checkpoint.exists():
                require(read(checkpoint) == current, f"Evidence changed since collection: {stage}")
            else:
                save(checkpoint, current)
                self.event(summary["state"], progress=summary)
        return summary

    def collect(self, resume=False, reason=None):
        require(resume or not self.started(), "Collection already started: use pipeline resume")
        if not resume:
            self.online()
        approval = self.approved()
        for stage in DESIGN:
            recovery = stage == PROV and reason is not None
            state = self.inspect(stage, approval, recovery=recovery)
            if state["analysis_eligible"]:
                require(not recovery, "No unresolved provisioning mismatch")
                continue
            require(not reason or stage != BAND, "Image recovery is only valid after the integrated BandProfile experiment")
            options = resume_environment(stage, self.root / DIRS[stage])
            if recovery:
                require(resume and options["RESUME"] == "1" and reason.strip(),
                        "Image recovery requires prior attempts and a reason")
                options["RECOVER_IMAGE_MISMATCH"] = reason
            admission = self.admit(stage)
            require(self.frozen_files() == read(self.meta / "prepared.json")["sha256"]
                    and approval == self.approved(), "Campaign changed before collection")
            live_commit(self.identity["commit"])
            save(self.meta / "admissions" / stage / (stamp() + ".json"),
                 dict(admission, approval=approval, utc=audit.utc(), options=options))
            # The runner validates and normalizes BAND exit 3. All remaining nonzero
            # codes are stops, never an invitation to repeat a scientific observation.
            self.command(stage, [EVALUATE, stage], **options)
            live_commit(self.identity["commit"])
            require(self.frozen_files() == read(self.meta / "prepared.json")["sha256"],
                    "Campaign changed during collection")
            require(self.inspect(stage, approval)["analysis_eligible"],
                    f"{stage}: collector returned without complete evidence")

    def evidence(self, partial=False):
        self.frozen()
        approval = self.approved()
        results = {}
        for stage in DESIGN:
            result = self.inspect(stage, approval)
            require(partial or result["analysis_eligible"],
                    f"{stage} incomplete: resume or request analyze --partial")
            results[stage] = result
        return results

    def analysis_spec(self, name, partial):
        source = ANALYSES[name]
        if source is None:
            from analysis.lifecycle_statistics import inventory
            folder = HISTORY / "lifecycle"
            inputs = inventory(folder)
            args = ["--input-dir", str(folder)]
        else:
            folder = self.root / DIRS[source]
            inputs = {"collection": sha(self.meta / "collected" / f"{source}.json")}
            args = ["--campaign", str(folder)]
            if name == "provisioning_uncertainty":
                from analysis.provisioning_uncertainty import input_hashes
                inputs.update(input_hashes(folder))
                args += ["--resamples", "20000", "--seed", "20261226",
                         "--confidence-level", "0.95"]
            elif name == PROV:
                from benchmarks.load.provisioning_validation import CALIBRATION
                inputs["calibration"] = sha(CALIBRATION)
            elif name == POLL:
                from analysis.readiness_polling_sensitivity import input_hashes
                inputs.update(input_hashes(folder))
        script = f"analysis/{name}.py"
        return dict(name=name, partial=partial, campaign=self.identity["id"],
                    original_commit=self.identity["commit"], inputs=inputs,
                    script_sha256=sha(ROOT / script), command=[sys.executable, "-B", script, *args])

    def analysis(self, name, partial, *, verify=False, regenerate=False):
        from importlib import import_module
        self.step = "verify-analysis-" + name
        spec = self.analysis_spec(name, partial)
        parent = self.root / "analysis" / name / ("partial" if partial else "full")
        receipts = sorted(parent.glob("*/receipt.json"))
        if receipts and not regenerate:
            path = receipts[-1]
            record = read(path)
            folder = path.parent / "output"
            require(record["spec"] == spec and record["exit_code"] == 0
                    and record["outputs"] == files(self.root, folder)
                    and sha(self.root / record["log"]) == record["log_sha256"],
                    f"Analysis mismatch: review {name} before analyze --regenerate")
        else:
            require(not verify, f"Missing analysis: {name}")
            path = parent / stamp() / "receipt.json"
            folder = path.parent / "output"
            record = self.command("analyze-" + name, [*spec["command"], "--out-dir", str(folder)])
            require(self.analysis_spec(name, partial) == spec, f"Changed inputs: {name}")
            record.update(spec=spec, analysis_commit=git("rev-parse", "HEAD"),
                          outputs=files(self.root, folder))
        tables = (("summary", "deployments", "paired_comparisons") if name == PROV
                  else import_module(f"analysis.{name}").TABLES)
        require(all((folder / f"{table}.csv").is_file() for table in tables),
                f"Incomplete analysis tables: {name}")
        report = read(folder / f"{name}.json")
        if name != PROV:
            require(report["analysis_commit"] == record["analysis_commit"]
                    and report["input_sha256"] ==
                    {k: v for k, v in spec["inputs"].items() if k != "collection"},
                    f"Analysis provenance mismatch: {name}")
        if name in (PROV, "provisioning_uncertainty"):
            require(report["collection_complete"] and report["recalibration_performed"] is False
                    and report["plan_sha256"] == self.plans[PROV]["plan_sha256"],
                    f"Partial or incompatible provisioning report: {name}")
        if name in (POLL, "provisioning_uncertainty"):
            require(report["bootstrap"] == dict(resamples=20000, confidence_level=0.95,
                    seed=20261227 if name == POLL else 20261226), f"Unexpected bootstrap: {name}")
        if name == POLL:
            require(report["manifest"]["collection_complete"] and report["integrity"] == "verified"
                    and report["plan"]["plan_sha256"] == self.plans[POLL]["plan_sha256"],
                    "Incomplete polling analysis")
        if name == "lifecycle_statistics" and not partial:
            require(report["primary"]["status"] != "incomplete",
                    "Incomplete historical lifecycle blocks: review or use analyze --partial")
        if not path.exists():
            save(path, record)
        return {"receipt": str(path.relative_to(self.root)), "sha256": sha(path),
                "analysis_commit": record["analysis_commit"], "partial": partial}

    def analyze(self, partial=False, regenerate=False):
        results = self.evidence(partial)
        for name, stage in ANALYSES.items():
            if stage is None or results[stage]["analysis_eligible"]:
                self.analysis(name, partial, regenerate=regenerate)
        self.event("partial_analysis" if partial else "analyzed", stages=results)

    def validate(self):
        results = self.evidence()
        self.step = "validate"
        reports = {name: self.analysis(name, False, verify=True) for name in ANALYSES}
        self.step = "validate"
        total = sum(s["retained"] for s in results.values())
        require(total == sum(s["planned"] for s in results.values()) == 180,
                "Experimental denominators do not match")
        consolidated = dict(self.identity, protocol=PROTOCOL, stages=results, analyses=reports,
                            tests=self.approved(), retained=total, integrity="verified",
                            status="completed_with_findings" if any(
                                s["state"] == "completed_with_findings" for s in results.values()
                            ) else "completed")
        sums = self.frozen_files()
        for name in ("00_host_audit", "01_tests", "logs", "analysis", "host_telemetry",
                     "meta/preflight", "meta/admissions", "meta/stages",
                     "meta/collected", "meta/events", "meta/recovery", *DIRS.values()):
            sums.update(files(self.root, self.root / name))
        for name in ("prepared.json", "attempts.tsv", "failures.log", "preflight_host.txt", "agent_sha.txt",
                     "image_id.txt"):
            path = self.meta / name
            if path.is_file():
                sums["meta/" + name] = sha(path)
        for stage in DESIGN:
            recorded = read(self.meta / "collected" / f"{stage}.json")
            require(all(sums.get(k) == v for k, v in recorded["artifacts"].items()),
                    f"Changed during validation: {stage}")
        private_key = re.compile(rb"-----BEGIN (?:[A-Z0-9]+ )*PRIVATE KEY-----")
        for name in sums:
            with (self.root / name).open("rb") as stream:
                previous = b""
                for chunk in iter(lambda: stream.read(1 << 20), b""):
                    data = previous + chunk
                    require(not private_key.search(data),
                            f"Private key material found in campaign artifact: {name}")
                    previous = data[-128:]
        # Each validation is a snapshot. Its own checksum list and later events are outside it.
        destination = self.meta / "validation" / stamp()
        manifest = destination / "manifest.json"
        save(manifest, dict(consolidated, validated_utc=audit.utc()))
        sums[str(manifest.relative_to(self.root))] = sha(manifest)
        with (destination / "checksums.sha256").open("x", encoding="utf-8") as f:
            for name, digest in sorted(sums.items()):
                f.write(f"{digest}  {name}\n")
        self.event(consolidated["status"], manifest=str(manifest.relative_to(self.root)))
        print(manifest)

    def status(self):
        """No lock, recovery functions, discovery, subprocesses or writes."""
        identity = read(self.meta / "campaign.json")
        image = self.meta / "image.json"
        if image.exists():
            identity.update(read(image))
        events = sorted((self.meta / "events").glob("*.json"))
        last = read(events[-1]) if events else {}
        prepared = (self.meta / "prepared.json").exists()
        suites = sorted((self.root / "01_tests").glob("*"))
        tests = "pending"
        if suites:
            tests = "approved" if (suites[-1] / "approval.json").exists() else "incomplete"
        stages = {}
        for name, rel in audit.PLAN_PATHS.items():
            default = dict(planned=identity["design"][name]["count"], retained=0)
            if not (self.root / rel).exists():
                stages[name] = dict(default, state="integrity_failure" if prepared else "pending")
                continue
            try:
                plan = load_plan(self.root, name)
                stages[name] = inspect_stage(self.root, name, plan, identity, strict=False)
                stage = stages[name]
                checkpoint = self.meta / "collected" / f"{name}.json"
                if checkpoint.exists():
                    summary = read(checkpoint)["summary"]
                    require(all(stage[k] == summary[k] for k in ("attempts", "retained", "state")),
                            "Progress differs from certified evidence")
                    stage.update(integrity="previously_verified", analysis_eligible=True)
                elif marker(self.root, name).exists() and stage["pending"]:
                    stage["state"] = "integrity_failure"
                elif last.get("step") == name and last.get("state") == "running":
                    stage["state"] = "running"
            except (ImportError, KeyError, OSError, TypeError, ValueError) as exc:
                stages[name] = dict(default, state="unavailable", reason=str(exc))
        total = sum(s["planned"] for s in stages.values())
        retained = sum(s["retained"] for s in stages.values())
        now = datetime.now(timezone.utc)
        activity = 0
        for p in self.root.rglob("*"):
            try:
                if not p.is_symlink() and p.is_file():
                    activity = max(activity, p.stat().st_mtime)
            except FileNotFoundError:
                continue  # temporary file atomically replaced by a live collector
        finished = last.get("step") == "validate" and "manifest" in last
        unknown = any(s["state"] in ("unavailable", "integrity_failure") for s in stages.values())
        action = ("inspect unavailable evidence" if unknown else "review evidence" if finished else
                  "monitor" if last.get("state") == "running" else
                  "inspect test log and repeat tests" if tests == "incomplete" else
                  "inspect logs and resume" if last.get("state") in ("blocked", "interrupted") else
                  "resume" if not prepared else "tests" if tests != "approved" else
                  "analyze / validate" if retained == total else "resume" if self.started() else "collect")
        end = datetime.fromisoformat(last["utc"]) if finished else now
        return dict(campaign=identity["id"], commit=identity["commit"], branch=identity["branch"],
                    image=identity["image_tag"], image_id=identity.get("image_id"),
                    started_utc=identity["started_utc"], current=last.get("step"),
                    state=last.get("state"), preparation="prepared" if prepared else "pending",
                    tests=tests, last_activity=datetime.fromtimestamp(activity, timezone.utc).isoformat(),
                    elapsed_seconds=round((end - datetime.fromisoformat(identity["started_utc"])).total_seconds()),
                    stages=stages, planned=total, retained=None if unknown else retained,
                    pending=None if unknown else total - retained,
                    **{k: sum(s.get(k, 0) for s in stages.values())
                       for k in ("failures", "inconclusive", "recoverable", "unresolved")},
                    collection=("integrity_failure" if unknown else
                                "completed_with_findings" if retained == total and any(
                                    s["state"] == "completed_with_findings" for s in stages.values())
                                else "completed" if retained == total else
                                "running" if last.get("state") == "running" and self.started() else
                                "incomplete" if self.started() else "pending"),
                    integrity=("integrity_failure" if any(
                                   s["state"] == "integrity_failure" for s in stages.values())
                               else "previously_verified" if all(
                                   s.get("integrity") == "previously_verified" for s in stages.values())
                               else "not_certified"),
                    scientific_outcome=("findings" if any(
                                            s.get("scientific_outcome") == "findings"
                                            for s in stages.values())
                                        else "no_findings" if retained == total else "pending"),
                    analysis_eligible=[name for name, s in stages.items()
                                       if s.get("analysis_eligible")],
                    intervention_required=bool(unknown or tests == "incomplete" or
                                               last.get("state") in ("blocked", "interrupted")),
                    next_action=action)

    def execute(self, args):
        action = args.action
        if action in ("run", "prepare"):
            self.begin()
        else:
            self.open()
        self.step = action
        if action in ("run", "prepare") or (action == "resume" and not
                                            (self.meta / "prepared.json").exists()):
            self.prepare()
        if action == "prepare":
            return
        if action in ("run", "resume", "collect", "tests"):
            self.frozen()
        if action in ("tests", "run") or (action == "resume" and not
                                          any((self.root / "01_tests").glob("*"))):
            self.tests()
        if action in ("collect", "run", "resume"):
            self.step = "collect"
            self.collect(action == "resume", args.recover_image_mismatch)
        if action in ("run", "resume", "analyze"):
            self.analyze(args.partial, args.regenerate)
        if action in ("run", "resume", "validate"):
            self.validate()


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("plan", "prepare", "tests", "collect", "analyze",
                                           "validate", "status", "resume", "run"))
    parser.add_argument("--partial", action="store_true", help="Analyze completed stages only")
    parser.add_argument("--regenerate", action="store_true", help="Create new analysis versions")
    parser.add_argument("--recover-image-mismatch", metavar="REASON")
    args = parser.parse_args(argv)
    if (args.partial or args.regenerate) and args.action != "analyze":
        parser.error("--partial and --regenerate require analyze")
    if args.recover_image_mismatch is not None and (args.action != "resume" or
                                                   not args.recover_image_mismatch.strip()):
        parser.error("Only resume accepts an explicit, nonempty image recovery reason")
    if args.action == "plan":
        print(json.dumps(dict(version=VERSION, sequence=["prepare", "tests", *DESIGN,
                         "analyze", "validate"], design=DESIGN, analyses=list(ANALYSES),
                         planned=sum(d["count"] for d in DESIGN.values())), indent=2))
        return 0
    try:
        root = output_root(os.environ.get("OUT_ROOT"))
        if args.action == "status":
            print(json.dumps(Campaign(root).status(), indent=2, ensure_ascii=False))
            return 0
        if args.action in ("run", "prepare"):
            live_commit()
        with exclusive(root, args.action in ("run", "prepare")) as fds:
            campaign = Campaign(root, fds)
            for sig in (signal.SIGINT, signal.SIGTERM):
                signal.signal(sig, interrupt)
            try:
                campaign.execute(args)
            except (Exception, Stopped) as exc:
                if campaign.identity and (campaign.meta / "campaign.json").exists():
                    campaign.event("interrupted" if isinstance(exc, Stopped) else "blocked",
                                   error=type(exc).__name__, exit_code=getattr(exc, "returncode", None))
                raise
    except Stopped as exc:
        return 128 + exc.signum
    except subprocess.CalledProcessError as exc:
        print(f"Command failed ({exc.returncode}); review campaign logs", file=sys.stderr)
        return exc.returncode if exc.returncode > 0 else 128 - exc.returncode
    except (ImportError, ValueError, OSError, KeyError, TypeError, RuntimeError, csv.Error) as exc:
        print(f"Campaign blocked: {exc}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
