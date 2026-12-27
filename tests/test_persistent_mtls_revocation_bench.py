"""Unit tests for the persistent mTLS revocation harness; no Docker or network."""

from __future__ import annotations

import copy
import csv
import shutil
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

from benchmarks.load import persistent_mtls_revocation_bench as bench  # noqa: E402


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

    def test_incomplete_transport_identity_is_not_reconnection_evidence(self):
        fields = ("server_instance", "server_generation", "socket_inode",
                  "local_address", "remote_address")
        for field in fields:
            for missing_index in (0, 1):
                for remove in (False, True):
                    with self.subTest(field=field, missing_index=missing_index, remove=remove):
                        requests = [self.initial(), connection("second")]
                        requests[1]["connection_classification"] = bench.classify_connection(
                            requests[1], requests[0])
                        for request in requests:
                            request["transport_id"] = bench.digest(
                                list(bench.endpoint_key(request)))[:24]
                        incomplete = requests[missing_index]
                        if remove:
                            incomplete.pop(field)
                        else:
                            incomplete[field] = None
                        self.assertIsNone(bench.endpoint_key(incomplete))
                        # Historical records may contain identifiers derived from partial data.
                        incomplete["transport_id"] = "legacy-partial-transport"
                        self.assertEqual(
                            bench.classify_connection(requests[1], requests[0]),
                            "insufficient_evidence")
                        self.assertEqual(
                            bench.continuity_label(bench.continuity(requests)),
                            "insufficient_evidence")

    def test_incomplete_identity_preserves_independent_reconnection_evidence(self):
        fields = ("server_instance", "server_generation", "socket_inode",
                  "local_address", "remote_address")
        changes = {
            "server_instance": {"server_instance": "another-container"},
            "server_generation": {"server_generation": 2},
            "tcp": {"tcp_connections_started": 1},
            "tls": {"tls_handshakes_started": 1, "tls_handshakes_completed": 1},
            "resumed": {
                "tcp_connections_started": 1, "tls_handshakes_started": 1,
                "tls_handshakes_completed": 1, "session_resumed": True,
            },
        }
        for field in fields:
            for name, change in changes.items():
                if field in change:
                    continue
                for missing_index in (0, 1):
                    with self.subTest(field=field, change=name, missing_index=missing_index):
                        requests = [self.initial(), connection("second")]
                        requests[missing_index][field] = None
                        requests[1].update(change)
                        requests[1]["connection_classification"] = bench.classify_connection(
                            requests[1], requests[0])
                        self.assertEqual(
                            bench.continuity_label(bench.continuity(requests)),
                            "reconnection_observed")

    def test_actual_server_changes_break_continuity(self):
        for field, value in (("server_instance", "another-container"),
                             ("server_generation", 2)):
            with self.subTest(field=field):
                first = self.initial()
                second = connection("second")
                second[field] = value
                second["connection_classification"] = bench.classify_connection(second, first)
                self.assertNotEqual(bench.endpoint_key(first), bench.endpoint_key(second))
                self.assertIs(bench.continuity([first, second]), False)
                third = connection("third")
                third[field] = value
                third["connection_classification"] = "reused_connection"
                first[field] = None
                self.assertIs(bench.continuity([first, second, third]), None)
                third[field] = "third-container" if field == "server_instance" else 3
                self.assertIs(bench.continuity([first, second, third]), False)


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


class LaboratoryPkiTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.record = {
            "run_id": "pki-test", "temporary_directories": [],
        }
        self.lab = bench.Lab(
            self.record, Path(self.tmp.name) / "record.json", "image",
        )
        self.lab.prepare_pki()
        self.addCleanup(shutil.rmtree, self.lab.certs, ignore_errors=True)

    def validate(self):
        return bench.validate_pki(self.lab.certs, self.record["certificates"])

    def assert_rejected(self, filename):
        with self.assertRaises(bench.Stop) as caught:
            self.validate()
        self.assertEqual(caught.exception.classification, "preparation_failure")
        message = str(caught.exception)
        self.assertIn(filename, message)
        self.assertNotIn("BEGIN", message)

    def test_prepared_certificates_match_private_keys(self):
        from cryptography import x509
        from cryptography.hazmat.primitives import serialization

        for name in ("server", "client", "control", "domain_proxy"):
            with self.subTest(identity=name):
                key_path = self.lab.certs / f"{name}.key"
                data = key_path.read_bytes()
                self.assertIn(b"PRIVATE KEY-----", data)
                self.assertNotIn(b"-----BEGIN CERTIFICATE-----", data)
                key = serialization.load_pem_private_key(data, password=None)
                cert = x509.load_pem_x509_certificate(
                    (self.lab.certs / f"{name}.cert").read_bytes()
                )
                encoding = (serialization.Encoding.DER,
                            serialization.PublicFormat.SubjectPublicKeyInfo)
                self.assertEqual(
                    key.public_key().public_bytes(*encoding),
                    cert.public_key().public_bytes(*encoding),
                )
                self.assertEqual(key_path.stat().st_mode & 0o777, 0o600)
        self.assertEqual(self.lab.certs.stat().st_mode & 0o777, 0o700)
        self.assertTrue(self.validate()["valid"])
        stored = self.lab.path.read_text(encoding="utf-8")
        self.assertNotIn("PRIVATE KEY", stored)
        self.assertEqual(
            self.record["pki_validation"]["admin_certificate_sha256"],
            self.record["certificates"]["domain_proxy"]["sha256"],
        )

    def test_certificate_written_as_private_key_is_rejected(self):
        for name in ("control", "domain_proxy"):
            with self.subTest(identity=name):
                path = self.lab.certs / f"{name}.key"
                original = path.read_bytes()
                try:
                    path.write_bytes((self.lab.certs / f"{name}.cert").read_bytes())
                    self.assert_rejected(f"{name}.key")
                finally:
                    path.write_bytes(original)

    def test_private_key_of_another_certificate_is_rejected(self):
        path = self.lab.certs / "control.key"
        path.write_bytes((self.lab.certs / "client.key").read_bytes())
        self.assert_rejected("control.key")

    def test_missing_server_file_and_initial_crl_are_rejected(self):
        for filename in ("server.cert", "server.key", "ca.cert", "crl/ca.crl.pem"):
            with self.subTest(filename=filename):
                path = self.lab.certs / filename
                original = path.read_bytes()
                try:
                    path.unlink()
                    with self.assertRaises(bench.Stop):
                        self.validate()
                finally:
                    path.write_bytes(original)
                    if filename.endswith(".key"):
                        path.chmod(0o600)

    def test_expired_certificate_and_changed_admin_fingerprint_are_rejected(self):
        future = datetime.now(timezone.utc) + timedelta(days=2)
        with mock.patch.object(bench, "datetime", wraps=datetime) as clock:
            clock.now.return_value = future
            with self.assertRaisesRegex(bench.Stop, "validity"):
                self.validate()
        self.record["certificates"]["domain_proxy"]["sha256"] = "00"
        self.assert_rejected("domain_proxy.cert")


class ObservationPreservationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        patcher = mock.patch.object(bench, "Client", FakeClient)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.root = Path(self.tmp.name)
        self.count = 0

    def lab(self, scenario):
        self.count += 1
        directory = self.root / f"lab{self.count}"
        directory.mkdir()
        lab = FakeLab(scenario, directory)
        lab.record["key"] = f"{scenario}001"
        lab.container_id = "container"
        lab.prepare_pki = lambda: None
        lab.start = lambda: None
        lab.cleanup = lambda: []
        return lab

    def finish(self, lab, scenario_function):
        with mock.patch.object(bench, f"scenario_{lab.record['scenario'].lower()}",
                               side_effect=scenario_function):
            return bench.run_repetition(lab)

    def fail_at(self, lab, step, error):
        original = lab.observe

        def observe(current, *args, **kwargs):
            if current == step:
                raise error
            return original(current, *args, **kwargs)

        lab.observe = observe

    def reconnect(self, record, client, from_step, through_step=None):
        active = False
        first = True
        for request in record["requests"]:
            if request.get("client") != f"{record['run_id']}/{client}":
                continue
            if request["step"] == from_step:
                active = True
            if active:
                request["local_address"] = ["127.0.0.1", 45000]
                request["socket_inode"] = 999
                request["transport_id"] = "second-transport"
                request["connection_id"] = "second-connection"
                request["tcp_connections_started"] = int(first)
                request["tls_handshakes_started"] = int(first)
                request["tls_handshakes_completed"] = int(first)
                request["connection_classification"] = (
                    "automatic_reconnection" if first else "reused_connection"
                )
                first = False
            if through_step and request["step"] == through_step:
                break

    def test_unexpected_behavior_before_harness_exception_is_preserved(self):
        lab = self.lab("A")
        lab.overrides["A8"] = {
            "http_status": 200,
            "body": {"status": "ok", "peerCertificateHash": "CLIENT"},
        }
        self.fail_at(lab, "A9_control", RuntimeError("later collection failed"))
        self.finish(lab, bench.scenario_a)
        record = lab.record
        self.assertEqual(record["classification"], "unexpected_behavior")
        self.assertEqual(
            record["scientific_observations"]["A8"]["classification"],
            "unexpected_behavior",
        )
        self.assertEqual(record["execution"]["harness_status"], "failed")
        self.assertEqual(record["coverage"]["status"], "partial")
        self.assertFalse(record["resume"]["eligible"])
        self.assertEqual(
            bench.retained_attempts([(Path("a.json"), record)])["A001"]["run_id"],
            record["run_id"],
        )

    def test_unexpected_sas_response_before_snapshot_failure_is_preserved(self):
        lab = self.lab("B")
        lab.overrides["B10"] = {
            "http_status": 200,
            "body": {"heartbeatResponse": [{"response": {"responseCode": 0}}]},
        }
        original = lab.snapshot

        def snapshot(name):
            if name == "after_heartbeat":
                raise RuntimeError("snapshot failed")
            return original(name)

        lab.snapshot = snapshot
        self.finish(lab, bench.scenario_b)
        self.assertEqual(lab.record["classification"], "unexpected_behavior")
        self.assertEqual(
            lab.record["scientific_observations"]["B10"]["observed"]["sas_response_code"],
            0,
        )

    def test_system_failure_followed_by_external_interruption(self):
        lab = self.lab("A")
        lab.overrides["A8"] = {"http_status": 500, "body": {"detail": "error"}}
        self.fail_at(lab, "A9_control", KeyboardInterrupt())
        self.assertTrue(self.finish(lab, bench.scenario_a))
        self.assertEqual(lab.record["classification"], "system_failure")
        self.assertEqual(lab.record["execution"]["harness_status"], "interrupted")
        self.assertEqual(
            lab.record["scientific_observations"]["A8"]["classification"],
            "system_failure",
        )
        self.assertFalse(lab.record["resume"]["eligible"])

        second = self.lab("A")
        original = bench.scenario_a

        def system_failure(current):
            original(current)
            raise bench.Stop("system_failure", "server stopped")

        second.cleanup = mock.Mock(side_effect=KeyboardInterrupt())
        self.assertTrue(self.finish(second, system_failure))
        self.assertEqual(second.record["classification"], "system_failure")
        self.assertEqual(second.record["failure"]["classification"], "system_failure")
        self.assertEqual(
            second.record["execution"]["secondary_failures"][0]["classification"],
            "interrupted",
        )

    def test_partial_intervention_preserves_confirmed_removal(self):
        lab = self.lab("A")
        self.fail_at(lab, "A11", RuntimeError("restoration check interrupted"))
        self.finish(lab, bench.scenario_a)
        record = lab.record
        self.assertEqual(record["classification"], "inconclusive")
        self.assertEqual(record["coverage"]["status"], "partial")
        self.assertEqual(record["coverage"]["restoration"], "incomplete")
        self.assertEqual(
            record["scientific_observations"]["A8"]["classification"],
            "expected_behavior",
        )
        self.assertEqual(record["connection_windows"]["A5_A8"]["status"], "confirmed")
        self.assertEqual(
            record["connection_windows"]["A8_A11"]["status"], "insufficient_evidence",
        )
        self.assertIn("A11", record["coverage"]["missing_steps"])
        self.assertFalse(record["resume"]["eligible"])
        self.assertIn("A8", [row["step"] for row in record["rows"]])

    def test_reconnection_before_critical_window(self):
        lab = self.lab("B")
        bench.scenario_b(lab)
        record = lab.record
        self.reconnect(record, "subject", "B4_grant_subject")
        bench.finalize_evidence(record)
        self.assertEqual(record["connection_windows"]["B6_B10"]["status"], "confirmed")
        self.assertEqual(
            record["connection_windows"]["B_global"]["status"], "reconnection_observed",
        )
        self.assertEqual(record["classification"], "expected_behavior")

        lab_a = self.lab("A")
        bench.scenario_a(lab_a)
        self.reconnect(lab_a.record, "subject", "A5")
        bench.finalize_evidence(lab_a.record)
        self.assertEqual(
            lab_a.record["connection_windows"]["A5_A8"]["status"], "confirmed",
        )
        self.assertEqual(
            lab_a.record["connection_windows"]["A4_A11"]["status"],
            "reconnection_observed",
        )
        self.assertEqual(lab_a.record["classification"], "expected_behavior")

    def test_reconnection_within_critical_window(self):
        for scenario, step, window in (
            ("A", "A8", "A5_A8"),
            ("B", "B10", "B6_B10"),
            ("C", "C7", "C3_C7"),
        ):
            with self.subTest(scenario=scenario):
                lab = self.lab(scenario)
                if scenario == "C":
                    lab.overrides["C12"] = {
                        "http_status": None, "outcome": "certificate_revoked", "body": None,
                    }
                    with mock.patch.object(bench, "resumption_probe", return_value={}):
                        bench.scenario_c(lab)
                else:
                    {"A": bench.scenario_a, "B": bench.scenario_b}[scenario](lab)
                self.reconnect(lab.record, "subject", step)
                bench.finalize_evidence(lab.record)
                self.assertEqual(
                    lab.record["connection_windows"][window]["status"],
                    "reconnection_observed",
                )
                self.assertEqual(lab.record["classification"], "inconclusive")

    def test_intermediate_probe_reconnection_breaks_heartbeat_window(self):
        lab = self.lab("B")
        bench.scenario_b(lab)
        requests = lab.record["requests"]
        index = next(i for i, r in enumerate(requests) if r["step"] == "B10")
        probe = copy.deepcopy(requests[index - 1])
        subject = next(r for r in requests if r["step"] == "B6")
        probe = copy.deepcopy(subject)
        probe.update({
            "step": "B7_keepalive_subject", "request_id": "probe",
            "keepalive_probe": True,
        })
        requests.insert(index, probe)
        self.reconnect(lab.record, "subject", "B7_keepalive_subject")
        bench.finalize_evidence(lab.record)
        window = lab.record["connection_windows"]["B6_B10"]
        self.assertEqual(window["status"], "reconnection_observed")
        self.assertEqual(window["intermediate_probes"], 1)
        self.assertEqual(lab.record["heartbeat_timing"]["intermediate_probes_subject"], 1)
        self.assertEqual(lab.record["classification"], "inconclusive")

    def test_reconnection_after_critical_window(self):
        lab = self.lab("A")
        bench.scenario_a(lab)
        self.reconnect(lab.record, "subject", "A11")
        bench.finalize_evidence(lab.record)
        windows = lab.record["connection_windows"]
        self.assertEqual(windows["A5_A8"]["status"], "confirmed")
        self.assertEqual(windows["A8_A11"]["status"], "reconnection_observed")
        self.assertEqual(
            lab.record["scientific_observations"]["A8"]["classification"],
            "expected_behavior",
        )

        lab_b = self.lab("B")
        bench.scenario_b(lab_b)
        later = copy.deepcopy(next(
            r for r in lab_b.record["requests"] if r["step"] == "B10"
        ))
        later.update({"step": "B_later", "request_id": "later"})
        lab_b.record["requests"].append(later)
        self.reconnect(lab_b.record, "subject", "B_later")
        bench.finalize_evidence(lab_b.record)
        self.assertEqual(
            lab_b.record["connection_windows"]["B6_B10"]["status"], "confirmed",
        )
        self.assertEqual(
            lab_b.record["connection_windows"]["B_global"]["status"],
            "reconnection_observed",
        )
        self.assertEqual(lab_b.record["classification"], "expected_behavior")

    def test_intermediate_baseline_on_established_connection(self):
        lab = self.lab("A")
        bench.scenario_a(lab)
        a5 = lab.observations["A5"]
        self.assertEqual(a5["connection_classification"], "reused_connection")
        self.assertEqual(a5["tcp_connections_started"], 0)
        self.assertTrue(bench.valid_baseline(a5))
        self.assertIs(bench.continuity([a5, lab.observations["A8"]]), True)

    def test_missing_transport_evidence_is_insufficient(self):
        for field in ("local_address", "remote_address", "socket_inode",
                      "server_instance", "server_generation"):
            with self.subTest(field=field):
                lab = self.lab("A")
                bench.scenario_a(lab)
                lab.observations["A5"][field] = None
                bench.finalize_evidence(lab.record)
                self.assertEqual(
                    lab.record["connection_windows"]["A5_A8"]["status"],
                    "insufficient_evidence",
                )
                self.assertEqual(lab.record["classification"], "inconclusive")

        lab = self.lab("A")
        bench.scenario_a(lab)
        lab.observations["A8"]["connection_classification"] = "insufficient_evidence"
        self.assertIsNone(bench.continuity([
            lab.observations["A5"], lab.observations["A8"],
        ]))

    def test_resume_preserves_all_attempts_and_observations(self):
        out = self.root / "out"
        first = self.lab("A")
        first.record["run_id"] = "first"
        first.record["failure"] = {
            "classification": "preparation_failure", "message": "not ready",
        }
        first.record["status"] = "finished"
        first.record["cleanup_completed"] = True
        bench.finalize_evidence(first.record)
        first_path = out / "attempts" / "0001.json"
        bench.save_json(first_path, first.record)
        first_bytes = first_path.read_bytes()

        second = self.lab("A")
        second.overrides["A8"] = {
            "http_status": 200,
            "body": {"status": "ok", "peerCertificateHash": "CLIENT"},
        }
        self.fail_at(second, "A9_control", KeyboardInterrupt())
        with self.assertRaises(KeyboardInterrupt):
            bench.scenario_a(second)
        second.record.update({
            "status": "running", "classification": "interrupted",
            "temporary_directories": [],
        })
        second_path = out / "attempts" / "0002.json"
        bench.save_json(second_path, second.record)

        plan = {
            "schedule": [{"key": "A001", "scenario": "A", "repetition": 1}],
            "plan_sha256": "plan", "pal_wait_sec": 10,
        }
        args = SimpleNamespace(resume=True, image="image", image_id=None)
        with (
            mock.patch.object(bench, "remove_owned", return_value=[]),
            mock.patch.object(bench, "inspect_image", return_value="image"),
            mock.patch.object(bench, "git_snapshot", return_value={"commit": "commit"}),
            mock.patch.object(bench, "capture_manifest",
                              side_effect=lambda **kw: {"invocations": []}),
            mock.patch.object(bench, "image_digest", return_value="digest"),
            mock.patch.object(bench, "wait_thermal_gate", return_value={"passed": True}),
            mock.patch.object(bench, "verify_complete"),
            mock.patch.object(bench, "run_repetition") as rerun,
        ):
            self.assertEqual(bench.execute(args, out, plan), 0)
            rerun.assert_not_called()

        self.assertEqual(first_path.read_bytes(), first_bytes)
        recovered = bench.read_json(second_path)
        self.assertEqual(recovered["classification"], "unexpected_behavior")
        self.assertEqual(recovered["coverage"]["status"], "partial")
        manifest = bench.read_json(out / "manifest.json")
        self.assertEqual(
            [a["run_id"] for a in manifest["attempt_history"]], ["first", "run"],
        )
        self.assertEqual(
            [a["retained"] for a in manifest["attempt_history"]], [False, True],
        )
        with (out / "summary.csv").open(newline="", encoding="utf-8") as fh:
            rows = list(csv.DictReader(fh))
        row = next(r for r in rows if r["step"] == "A8")
        self.assertEqual(row["continuity_A5_A8"], "confirmed")
        self.assertEqual(row["observation_classification"], "unexpected_behavior")
        self.assertEqual(json.loads(row["attempt_history"]), ["first", "run"])

    def test_early_heartbeat_with_valid_authorization(self):
        lab = self.lab("B")
        bench.scenario_b(lab)
        bench.finalize_evidence(lab.record)
        timing = lab.record["heartbeat_timing"]
        self.assertEqual(lab.record["classification"], "expected_behavior")
        self.assertEqual(timing["server_heartbeat_interval_sec"], 60)
        self.assertEqual(timing["second_heartbeat_type"], "early_experimental_heartbeat")
        self.assertLess(timing["observed_interval_sec"], 60)
        self.assertEqual(timing["intervention"], lab.record["change"]["started"])
        self.assertTrue(all(
            v > 0 for v in timing["remaining_before_intervention_sec"].values()
        ))
        self.assertTrue(all(
            v > 0 for v in timing["remaining_at_decision_sec"].values()
        ))
        self.assertEqual(timing["intermediate_probes_total"], 0)
        self.assertIn("not a WInnForum timing conformance test", timing["scope"])
        self.assertEqual(
            bench.parse_args(["--out-dir", str(self.root)]).pal_wait_sec, 10.0,
        )

    def test_natural_expiration_before_intervention(self):
        lab = self.lab("B")
        original = lab.snapshot

        def snapshot(name):
            if name == "before_change":
                expired = lab.future(-1)
                lab.state_db["grants"][0]["transmit_expire_time"] = expired
            return original(name)

        lab.snapshot = snapshot
        bench.scenario_b(lab)
        bench.finalize_evidence(lab.record)
        record = lab.record
        self.assertTrue(record["heartbeat_timing"]["expired_before_intervention"])
        self.assertEqual(record["classification"], "inconclusive")
        self.assertEqual(
            record["scientific_observations"]["B10"]["classification"], "inconclusive",
        )

        record["failure"] = {"classification": "interrupted", "message": "interrupted"}
        bench.finalize_evidence(record)
        self.assertEqual(record["classification"], "inconclusive")
        self.assertFalse(record["resume"]["eligible"])



if __name__ == "__main__":
    unittest.main()
