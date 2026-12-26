"""Unit tests for the persistent mTLS revocation harness; no Docker or network."""

from __future__ import annotations

import copy
import json
import subprocess
import sys
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
for path in (ROOT, ROOT / "benchmarks" / "load"):
    if str(path) not in sys.path:
        sys.path.insert(0, str(path))

import persistent_mtls_revocation_bench as bench  # noqa: E402


def connection(step: str = "first", *, new: bool = False, resumed: bool = False,
               port: int = 40000, inode: int = 100) -> dict:
    return {
        "step": step, "request_id": step,
        "local_address": ["127.0.0.1", port],
        "remote_address": ["127.0.0.1", 9000],
        "socket_inode": inode,
        "server_instance": "container", "server_generation": 1,
        "tcp_connections_started": int(new),
        "tls_handshakes_started": int(new),
        "tls_handshakes_completed": int(new),
        "http_trace_observed": True,
        "session_resumed": resumed,
        "new_handshake_observed": new,
    }


class ConnectionTests(unittest.TestCase):
    def initial(self) -> dict:
        first = connection(new=True)
        first["connection_classification"] = bench.classify_connection(first, None)
        return first

    def test_confirmed_reuse(self):
        first = self.initial()
        second = connection("second")
        second["connection_classification"] = bench.classify_connection(second, first)
        self.assertEqual(second["connection_classification"], "reused_connection")
        self.assertIs(bench.continuity([first, second]), True)

    def test_automatic_reconnection_is_inconclusive(self):
        first = self.initial()
        second = connection("second", new=True, port=40001, inode=101)
        second["connection_classification"] = bench.classify_connection(second, first)
        self.assertEqual(second["connection_classification"], "automatic_reconnection")
        self.assertIs(bench.continuity([first, second]), False)
        record = complete_record("A")
        record["continuity"] = bench.continuity([first, second])
        self.assertEqual(bench.classify_run(record)[0], "inconclusive")

    def test_new_handshake(self):
        first = self.initial()
        self.assertEqual(first["connection_classification"], "new_connection_new_tls_session")

    def test_session_resumption_is_a_new_connection(self):
        resumed = connection(new=True, resumed=True)
        self.assertEqual(
            bench.classify_connection(resumed, None),
            "new_connection_resumed_tls_session",
        )
        first = self.initial()
        resumed["connection_classification"] = bench.classify_connection(resumed, first)
        self.assertIs(bench.continuity([first, resumed]), False)

    def test_insufficient_connection_evidence(self):
        first = self.initial()
        second = connection("second")
        second["socket_inode"] = None
        second["connection_classification"] = bench.classify_connection(second, first)
        self.assertEqual(second["connection_classification"], "insufficient_evidence")
        self.assertIsNone(bench.continuity([first, second]))

    def test_server_generation_change_breaks_continuity(self):
        first = self.initial()
        second = connection("second")
        second["server_generation"] = 2
        second["connection_classification"] = bench.classify_connection(second, first)
        self.assertIs(bench.continuity([first, second]), False)


def complete_record(scenario: str) -> dict:
    steps = {
        "A": ("A4", "A5", "A8", "A11", "A5_control", "A9_control", "A11_control"),
        "B": ("B6", "B10", "B6_control", "B12_control"),
        "C": ("C3", "C4_control", "C7", "C8", "C9_control", "C12", "C13_control"),
    }[scenario]
    requests = []
    for step in steps:
        revoked = scenario == "C" and step == "C12"
        requests.append({
            "step": step,
            "http_status": None if revoked else 200,
            "outcome": "certificate_revoked" if revoked else "ok",
            "session_resumed": False,
        })
    return {
        "scenario": scenario, "requests": requests, "continuity": True,
        "change": {"persisted": True, "server_process_unchanged": True},
        "checks": {"observed": True},
    }


class FakeClient:
    def __init__(self, lab: "FakeLab", name: str, identity: str | None):
        self.lab = lab
        self.name = name
        self.identity = identity
        self.logical_id = f"{lab.run_id}/{name}"
        self.history: list[dict] = []
        self.ssl_object = None
        lab.clients.append(self)

    def request(self, step, method, path, body=None, *, keepalive=False):
        lab = self.lab
        obs = connection(step, new=not self.history, port=40000 + lab.clients.index(self))
        obs["request_id"] = f"r{len(lab.record['requests']) + 1}"
        obs.update({
            "client": self.logical_id, "started": bench.stamp(), "finished": bench.stamp(),
            "http_status": 200, "sas_response_code": None, "body": {},
            "keepalive_probe": keepalive,
        })
        obs["connection_classification"] = bench.classify_connection(
            obs, self.history[-1] if self.history else None,
        )
        if path == "/v1.3/status":
            fp = lab.fp(self.identity)
            if fp in bench.peers(lab.state_db):
                obs["body"] = {"status": "ok", "peerCertificateHash": fp}
            else:
                obs["http_status"] = 403
                obs["body"] = {"detail": "Peer SAS not authorized"}
        elif path == "/v1.2/registration":
            item = body["registrationRequest"][0]
            cbsd = f"{item['fccId']}/{item['cbsdSerialNumber']}"
            obs["body"] = {"registrationResponse": [{
                "cbsdId": cbsd, "response": {"responseCode": 0},
            }]}
        elif path == "/v1.2/grant":
            item = body["grantRequest"][0]
            low = item["operationParam"]["operationFrequencyRange"]["lowFrequency"]
            pal = next(p for p in lab.state_db["pal_records"] if p["low_frequency"] == low)
            grant_id = f"grant/{len(lab.state_db['grants']) + 1}"
            channel = "GAA" if lab.issue_gaa else "PAL"
            grant = {
                "grant_id": grant_id, "cbsd_id": item["cbsdId"],
                "channel_type": channel, "authorization_source_type": channel,
                "authorization_source_id": pal["pal_id"],
                "grant_expire_time": lab.future(900),
                "transmit_expire_time": None,
                "authorization_expires_at": lab.future(86400),
                "authorized": 0, "terminated": 0, "termination_reason": None,
            }
            lab.state_db["grants"].append(grant)
            obs["body"] = {"grantResponse": [{
                "grantId": grant_id, "channelType": channel,
                "response": {"responseCode": 0},
            }]}
        elif path == "/v1.2/heartbeat":
            item = body["heartbeatRequest"][0]
            grant = bench.find(lab.state_db["grants"], "grant_id", item["grantId"])
            code = 500 if grant["terminated"] else 0
            if code == 0:
                grant["authorized"] = 1
                grant["transmit_expire_time"] = lab.future(60)
            obs["body"] = {"heartbeatResponse": [{
                "response": {"responseCode": code},
                "heartbeatInterval": 60,
                "transmitExpireTime": grant["transmit_expire_time"],
            }]}
        elif path == "/v1.2/spectrumInquiry":
            obs["body"] = {"spectrumInquiryResponse": [{"response": {"responseCode": 0}}]}
        obs.update(copy.deepcopy(lab.overrides.get(step, {})))
        item = bench.sas_item(obs, path.rsplit("/", 1)[-1])
        obs["sas_response_code"] = (item.get("response") or {}).get("responseCode")
        obs.setdefault("outcome", bench.outcome(status=obs["http_status"]))
        self.history.append(obs)
        lab.record["requests"].append(obs)
        return obs

    def passive_state(self):
        return {"state": "open_idle"}

    def close(self):
        pass


class FakeLab:
    fp = bench.Lab.fp
    observe = bench.Lab.observe

    def __init__(self, scenario: str, directory: Path):
        self.run_id = "run"
        self.generation = 1
        self.clients = []
        self.observations = {}
        self.overrides = {}
        self.issue_gaa = False
        self.certs = directory
        (directory / "crl").mkdir()
        (directory / "crl" / "ca.crl.pem").write_text("initial")
        self.pki = SimpleNamespace(crl_dir=directory / "crl", write_crl=self.write_crl)
        self.record = {
            "scenario": scenario, "repetition": 1, "run_id": self.run_id,
            "requests": [], "events": [], "snapshots": {}, "rows": [],
            "pal_wait_sec": 0,
            "certificates": {
                name: {"sha1": name.upper(), "serial_number": str(i)}
                for i, name in enumerate(("client", "control"), 1)
            },
            "generations": [{"generation": 1, "crl_sha256_available_at_startup": "initial"}],
        }
        self.record["crls"] = {"initial": self.crl_info()}
        self.state_db = {
            "peer_sas": [], "cbsds": [], "grants": [],
            "pal_records": [], "authorization_sources": [],
        }

    @staticmethod
    def future(seconds):
        return (datetime.now(timezone.utc) + timedelta(seconds=seconds)).isoformat()

    def save(self):
        pass

    def event(self, name, **data):
        self.record["events"].append({"name": name, **data})

    def add_peer(self, identity, step):
        fp = self.fp(identity)
        if fp not in bench.peers(self.state_db):
            self.state_db["peer_sas"].append({"certificate_hash": fp})
        return {"http_status": 200}

    def db(self, remove_peer=None):
        if remove_peer is None:
            return copy.deepcopy(self.state_db)
        before = copy.deepcopy(self.state_db)
        self.state_db["peer_sas"] = [
            p for p in self.state_db["peer_sas"] if p["certificate_hash"] != remove_peer
        ]
        return {
            "deleted": len(before["peer_sas"]) - len(self.state_db["peer_sas"]),
            "before": before, "after": copy.deepcopy(self.state_db),
        }

    def snapshot(self, name):
        data = self.db()
        self.record["snapshots"][name] = {"state": data}
        return data

    def admin(self, step, kind, body):
        if kind == "pal_database_record":
            pal_id = body["palId"]
            self.state_db["pal_records"] = [
                p for p in self.state_db["pal_records"] if p["pal_id"] != pal_id
            ]
            self.state_db["authorization_sources"] = [
                a for a in self.state_db["authorization_sources"] if a["source_id"] != pal_id
            ]
            revoked = body["licenseStatus"] == "REVOKED"
            self.state_db["pal_records"].append({
                "pal_id": pal_id, "license_status": body["licenseStatus"],
                "low_frequency": body["channelAssignment"]["primaryAssignment"]["lowFrequency"],
            })
            self.state_db["authorization_sources"].append({
                "source_type": "PAL", "source_id": pal_id,
                "status": "REVOKED" if revoked else "ACTIVE",
            })
            if revoked:
                for grant in self.state_db["grants"]:
                    if grant["authorization_source_id"] == pal_id:
                        grant.update({
                            "terminated": 1, "authorized": 0,
                            "termination_reason": "AUTHORIZATION_REVOKED",
                        })
        return {"http_status": 200, "finished": bench.stamp()}

    def write_crl(self, *, revoked):
        (self.pki.crl_dir / "ca.crl.pem").write_text("updated" if revoked else "initial")

    def crl_info(self):
        value = (self.certs / "crl" / "ca.crl.pem").read_text()
        return {
            "sha256": value, "valid": True,
            "revoked_serials": ["1"] if value == "updated" else [],
        }

    def container_crl(self):
        return self.crl_info()["sha256"]

    def state(self):
        return {
            "container_id": "container", "running": True, "pid": self.generation,
            "started_at": str(self.generation), "restart_count": 0,
        }

    def restart(self):
        self.generation += 1
        self.record["generations"].append({
            "generation": self.generation,
            "crl_sha256_available_at_startup": self.container_crl(),
        })


class ScenarioTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        patcher = mock.patch.object(bench, "Client", FakeClient)
        patcher.start()
        self.addCleanup(patcher.stop)

    def lab(self, scenario):
        return FakeLab(scenario, Path(self.tmp.name))

    def run_c(self, lab):
        lab.overrides.setdefault("C12", {
            "http_status": None, "outcome": "certificate_revoked", "body": None,
        })
        with mock.patch.object(bench, "resumption_probe", return_value={}):
            bench.scenario_c(lab)
        return lab

    def test_sas_peer_authorization_removed_selectively(self):
        lab = self.lab("A")
        bench.scenario_a(lab)
        self.assertEqual(lab.observations["A8"]["http_status"], 403)
        self.assertEqual(
            bench.peers(lab.record["snapshots"]["after_change"]["state"]), {"CONTROL"},
        )
        self.assertEqual(lab.observations["A9_control"]["http_status"], 200)

    def test_sas_peer_authorization_restored(self):
        lab = self.lab("A")
        bench.scenario_a(lab)
        self.assertTrue(bench.peer_ok(lab.observations["A11"], "CLIENT"))
        self.assertEqual(bench.classify_run(lab.record)[0], "expected_behavior")

    def test_pal_derived_grant(self):
        lab = self.lab("B")
        bench.scenario_b(lab)
        self.assertTrue(lab.record["checks"]["pal_binding"])
        self.assertEqual(lab.record["termination"]["phase"], "during_pal_update")
        self.assertTrue(lab.record["checks"]["positive_control"])
        self.assertEqual(bench.classify_run(lab.record)[0], "expected_behavior")

    def test_grant_without_pal_association_stops_preparation(self):
        lab = self.lab("B")
        lab.issue_gaa = True
        with self.assertRaises(bench.Stop) as caught:
            bench.scenario_b(lab)
        self.assertEqual(caught.exception.classification, "preparation_failure")
        self.assertNotIn("change", lab.record)

    def test_revocation_distinguished_from_expiration(self):
        lab = self.lab("B")
        bench.scenario_b(lab)
        self.assertEqual(lab.record["termination"]["kind"], "revocation")
        expired = {"terminated": 1, "termination_reason": "AUTHORIZATION_EXPIRED"}
        self.assertEqual(bench.grant_termination_kind(expired), "expiration")
        active = {"terminated": 0}
        self.assertEqual(
            bench.termination_phase(active, active, expired),
            "during_subsequent_heartbeat",
        )
        lab.record["confounders"] = ["original_validity_expired"]
        self.assertEqual(bench.classify_run(lab.record)[0], "inconclusive")

    def test_sas_500_distinguished_from_http_500(self):
        sas = complete_record("B")
        heartbeat = next(r for r in sas["requests"] if r["step"] == "B10")
        heartbeat["sas_response_code"] = 500
        self.assertTrue(bench.sas_ok(heartbeat, 500))
        self.assertEqual(bench.classify_run(sas)[0], "expected_behavior")
        http = complete_record("B")
        next(r for r in http["requests"] if r["step"] == "B10")["http_status"] = 500
        self.assertEqual(bench.classify_run(http)[0], "system_failure")
        self.assertFalse(bench.sas_ok({"http_status": 500, "sas_response_code": None}, 500))

    def test_crl_update_and_process_restart(self):
        lab = self.run_c(self.lab("C"))
        self.assertTrue(lab.record["change"]["persisted"])
        self.assertTrue(lab.record["change"]["server_process_unchanged"])
        self.assertEqual(lab.record["crls"]["updated"]["revoked_serials"], ["1"])
        self.assertEqual(lab.generation, 2)
        self.assertEqual(bench.classify_run(lab.record)[0], "expected_behavior")

    def test_positive_certificate_control(self):
        lab = self.run_c(self.lab("C"))
        self.assertTrue(bench.peer_ok(lab.observations["C13_control"], "CONTROL"))
        self.assertTrue(lab.record["checks"]["positive_control"])

    def test_generic_transport_failure_does_not_prove_revocation(self):
        lab = self.lab("C")
        generic = bench.outcome(errors=[{"type": "ReadError", "message": "connection reset"}])
        self.assertEqual(generic, "transport_error")
        lab.overrides["C12"] = {"http_status": None, "outcome": generic, "body": None}
        self.run_c(lab)
        self.assertEqual(bench.classify_run(lab.record)[0], "inconclusive")
        self.assertEqual(
            bench.outcome(errors=[{"type": "SSLError", "reason": "SSLV3_ALERT_CERTIFICATE_REVOKED"}]),
            "certificate_revoked",
        )
        self.assertEqual(
            bench.outcome(errors=[{"type": "ConnectError", "errno": 111}]),
            "connection_refused",
        )
        self.assertEqual(
            bench.outcome(errors=[{"type": "ReadTimeout", "message": "timed out"}]),
            "timeout",
        )

    def test_unexpected_result_is_preserved_and_not_retried(self):
        lab = self.lab("A")
        lab.overrides["A8"] = {
            "http_status": 200,
            "body": {"status": "ok", "peerCertificateHash": "CLIENT"},
        }
        bench.scenario_a(lab)
        classification, _ = bench.classify_run(lab.record)
        self.assertEqual(classification, "unexpected_behavior")
        record = {
            **lab.record, "key": "A001", "classification": classification,
        }
        out = Path(self.tmp.name) / "out"
        bench.save_json(out / "attempts" / "0001.json", record)
        retained = bench.persist(out, {"schedule": [{"key": "A001"}]})
        self.assertEqual(retained["A001"]["classification"], "unexpected_behavior")
        self.assertNotIn(classification, bench.RETRYABLE)
        row = next(r for r in record["rows"] if r["step"] == "A8")
        self.assertEqual(row["http_status"], 200)


class CleanupTests(unittest.TestCase):
    def test_cleanup_removes_only_owned_resources(self):
        calls = []

        def fake_docker(*args, **kwargs):
            calls.append(args)
            if args[0] == "ps":
                output = "owned\nforeign\n"
            elif args[:2] == ("volume", "ls"):
                output = ""
            elif args == ("inspect", "owned"):
                output = json.dumps([{"Config": {"Labels": {bench.LABEL: "run"}}}])
            elif args == ("inspect", "foreign"):
                output = json.dumps([{"Config": {"Labels": {bench.LABEL: "other"}}}])
            else:
                output = ""
            return subprocess.CompletedProcess(args, 0, output, "")

        with mock.patch.object(bench, "docker", side_effect=fake_docker):
            errors = bench.remove_owned("run")
        self.assertIn(("rm", "-f", "-v", "owned"), calls)
        self.assertNotIn(("rm", "-f", "-v", "foreign"), calls)
        self.assertEqual(len(errors), 1)

        with tempfile.TemporaryDirectory() as parent:
            owned = Path(parent) / "owned"
            foreign = Path(parent) / "foreign"
            owned.mkdir()
            foreign.mkdir()
            (owned / ".sas-owner").write_text("run")
            (foreign / ".sas-owner").write_text("other")
            with mock.patch.object(bench.tempfile, "gettempdir", return_value=parent):
                bench.remove_temp(str(owned), "run")
                with self.assertRaises(RuntimeError):
                    bench.remove_temp(str(foreign), "run")
            self.assertFalse(owned.exists())
            self.assertTrue(foreign.exists())


if __name__ == "__main__":
    unittest.main()
