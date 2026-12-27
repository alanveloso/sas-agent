"""End-to-end characterization of authorization changes on persistent mTLS.

Uses disposable Docker instances of the real SAS Agent and a fresh laboratory
PKI per repetition. No production policy is changed by this benchmark.
"""

from __future__ import annotations

import argparse
import copy
import fcntl
import http.client
import json
import os
import re
import shutil
import signal
import socket
import ssl
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import httpx
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.x509.oid import ExtendedKeyUsageOID

LOAD_DIR = Path(__file__).resolve().parent
ROOT = LOAD_DIR.parents[1]
for _p in (LOAD_DIR, ROOT):
    if str(_p) not in sys.path:
        sys.path.insert(0, str(_p))

from benchmarks.load.cert_matrix_bench import _client_ctx  # noqa: E402
from benchmarks.load.common import (  # noqa: E402
    DockerRunSpec, build_mtls_context, capture_manifest, cert_sha256_fingerprint,
    docker_run, git_snapshot, image_digest, new_run_id, sha256_file, wait_http_200,
    wait_thermal_gate,
)
from benchmarks.load.provisioning_validation import (  # noqa: E402
    digest, freeze, inspect_image, read_json, save_json, write_csv,
)
from benchmarks.load.tls_mtls_overhead_bench import _observed_fields, _Trace  # noqa: E402

CAMPAIGN = "persistent_mtls_revocation"
LABEL = "sas-persistent-mtls-revocation"
SCENARIOS = ("A", "B", "C")
RETRYABLE = frozenset({"preparation_failure", "harness_failure", "interrupted"})
COMPLETED = frozenset({
    "expected_behavior", "unexpected_behavior", "inconclusive", "system_failure",
})
CORE_FILES = (
    "main.py", "database.py", "models/models.py", "domain/band_profile.py",
    "services/mtls_auth.py", "services/pal_service.py", "services/authorization_service.py",
    "services/heartbeat_service.py", "services/grant_service.py",
    "services/grant_validation.py", "services/registration_service.py",
    "services/spectrum_inquiry_service.py", "routes/sas_sas_routes.py",
    "routes/admin_routes.py", "routes/cbsd_routes.py",
)
SCRIPT_FILES = (
    "benchmarks/load/persistent_mtls_revocation_bench.py",
    "benchmarks/load/common.py", "benchmarks/load/cert_matrix_bench.py",
    "benchmarks/load/tls_mtls_overhead_bench.py",
    "benchmarks/load/provisioning_validation.py",
    "tests/test_tls_persistent_revocation.py",
    "scripts/evaluate.sh", "scripts/lib/run_campaign.sh",
)
TIMING = {
    "server_keepalive_sec": 5,
    "server_keepalive_source": "uvicorn default; main.py does not override timeout_keep_alive",
    "client_keepalive_expiry_sec": None,
    "client_default_keepalive_expiry_sec": 5.0,
    "http_timeout_sec": 10.0,
    "transport_retries": 0,
    "keepalive_probe_interval_sec": 2.0,
    "minimum_remaining_validity_sec": 5.0,
    "band_profile": "cbrs_winnforum",
    "experimental_differences": [
        "client idle expiry disabled; server keep-alive remains the application default",
        "isolated laboratory PKI generated for each repetition",
        "published port bound to 127.0.0.1",
    ],
}
FIELDS = [
    "scenario", "repetition", "run_id", "step", "change_event", "state_before",
    "state_after", "same_connection_confirmed", "connection_classification",
    "new_handshake_observed", "session_resumption", "http_status", "sas_response_code",
    "grant_state", "positive_control", "expected_result", "observed_result",
    "classification", "observation_classification", "continuity_window",
    "continuity_status", "global_continuity", "connection_windows",
    "harness_status", "observation_coverage", "resume_eligible",
    "artifact_integrity", "attempt_count", "attempt_history", "heartbeat_timing",
]

DB_SCRIPT = r'''
import json, sqlite3, sys
p = json.load(sys.stdin)
db = sqlite3.connect("file:/data/sas_mvp.db?mode=rw", uri=True, timeout=3)
db.row_factory = sqlite3.Row

def snapshot():
    return {
        table: [dict(r) for r in db.execute("SELECT * FROM " + table + " ORDER BY id")]
        for table in ("peer_sas", "cbsds", "grants", "pal_records", "authorization_sources")
    }

try:
    if "remove_peer" in p:
        db.execute("BEGIN IMMEDIATE")
        before = snapshot()
        cur = db.execute(
            "DELETE FROM peer_sas WHERE upper(certificate_hash) = upper(?)",
            (p["remove_peer"],),
        )
        if cur.rowcount != 1:
            db.rollback()
            raise RuntimeError("selective peer removal must match exactly one row")
        db.commit()
        result = {"deleted": cur.rowcount, "before": before, "after": snapshot()}
    else:
        db.execute("BEGIN")
        result = snapshot()
        db.rollback()
    print(json.dumps(result))
finally:
    db.close()
'''


class Stop(Exception):
    def __init__(self, classification: str, message: str):
        super().__init__(message)
        self.classification = classification


def stamp() -> dict[str, Any]:
    return {
        "utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
        "monotonic_sec": time.monotonic(),
    }


def redact(text: str) -> str:
    return re.sub(
        r"-----BEGIN [A-Z ]*PRIVATE KEY-----.*?-----END [A-Z ]*PRIVATE KEY-----",
        "[REDACTED PRIVATE KEY]", text, flags=re.S,
    )


def docker(*args: str, check: bool = True, input: str | None = None,
           timeout: float = 60) -> subprocess.CompletedProcess[str]:
    proc = subprocess.run(
        ["docker", *args], input=input, capture_output=True, text=True, timeout=timeout,
    )
    if check and proc.returncode != 0:
        raise RuntimeError(f"docker {args[0]} failed: {proc.stderr.strip()[:500]}")
    return proc


def owned_resources(run_id: str, kind: str) -> list[str]:
    if kind == "container":
        proc = docker("ps", "-a", "--no-trunc", "--filter", f"label={LABEL}={run_id}",
                      "--format", "{{.ID}}")
    else:
        proc = docker("volume", "ls", "--filter", f"label={LABEL}={run_id}",
                      "--format", "{{.Name}}")
    return [line.strip() for line in proc.stdout.splitlines() if line.strip()]


def remove_owned(run_id: str) -> list[str]:
    """Remove only Docker resources carrying this repetition's ownership label."""
    errors: list[str] = []
    for kind in ("container", "volume"):
        try:
            for resource in owned_resources(run_id, kind):
                try:
                    info = json.loads(docker(
                        "inspect" if kind == "container" else "volume",
                        *([] if kind == "container" else ["inspect"]),
                        resource,
                    ).stdout)[0]
                    labels = (
                        (info.get("Config") or {}).get("Labels")
                        if kind == "container" else info.get("Labels")
                    ) or {}
                    if labels.get(LABEL) != run_id:
                        raise RuntimeError(f"refusing to remove unowned {kind} {resource}")
                    if kind == "container":
                        docker("rm", "-f", "-v", resource)
                    else:
                        docker("volume", "rm", resource)
                except Exception as exc:  # noqa: BLE001
                    errors.append(f"{kind} {resource}: {exc}")
        except Exception as exc:  # noqa: BLE001
            errors.append(f"{kind}: {exc}")
    return errors


def remove_temp(path: str, run_id: str) -> None:
    p = Path(path)
    if not p.exists():
        return
    resolved = p.resolve()
    temp_root = Path(tempfile.gettempdir()).resolve()
    marker = p / ".sas-owner"
    if (
        p.is_symlink() or resolved.parent != temp_root
        or not marker.is_file() or marker.read_text(encoding="utf-8") != run_id
    ):
        raise RuntimeError(f"refusing to remove unowned temporary directory {p}")
    shutil.rmtree(p)


def info(stream: Any, name: str) -> Any:
    if stream is None:
        return None
    try:
        return stream.get_extra_info(name)
    except (OSError, ValueError, AttributeError):
        return None


def transport_snapshot(stream: Any) -> dict[str, Any]:
    local, remote = info(stream, "client_addr"), info(stream, "server_addr")
    sock = info(stream, "socket")
    inode = None
    if sock is not None:
        try:
            fd = sock.fileno()
            if fd >= 0:
                inode = os.fstat(fd).st_ino
        except (OSError, ValueError, AttributeError):
            pass
    return {
        "local_address": list(local[:2]) if local else None,
        "remote_address": list(remote[:2]) if remote else None,
        "socket_inode": inode,
    }


class Trace(_Trace):
    """Extend the existing benchmark trace with every event and endpoint."""

    def __init__(self) -> None:
        super().__init__()
        self.events: list[dict[str, Any]] = []
        self.stream: Any = None
        self.transport: dict[str, Any] = {}
        self.exceptions: list[BaseException] = []

    def __call__(self, name: str, data: dict[str, Any]) -> None:
        super().__call__(name, data)
        self.events.append({"event": name, **stamp()})
        if name in ("connection.connect_tcp.complete", "connection.start_tls.complete"):
            self.stream = data.get("return_value")
            self.capture(self.stream)
        exc = data.get("exception")
        if isinstance(exc, BaseException):
            self.exceptions.append(exc)

    def capture(self, stream: Any) -> None:
        if stream is None:
            return
        self.stream = stream
        current = transport_snapshot(stream)
        for key, value in current.items():
            if value is not None:
                self.transport[key] = value
            else:
                self.transport.setdefault(key, None)


def endpoint_key(obs: dict[str, Any]) -> tuple | None:
    local, remote = obs.get("local_address"), obs.get("remote_address")
    inode = obs.get("socket_inode")
    instance, generation = obs.get("server_instance"), obs.get("server_generation")
    if not local or not remote or inode is None or not instance or generation is None:
        return None
    return (
        tuple(local), tuple(remote), inode,
        instance, generation,
    )


def classify_connection(obs: dict[str, Any], previous: dict[str, Any] | None) -> str:
    tcp = obs.get("tcp_connections_started", 0)
    tls = obs.get("tls_handshakes_started", 0)
    if tcp or tls:
        if previous is not None:
            return "automatic_reconnection"
        if obs.get("tls_handshakes_completed", 0) != 1 or tcp != 1 or tls != 1:
            return "connection_establishment_failed"
        resumed = obs.get("session_resumed")
        if resumed is True:
            return "new_connection_resumed_tls_session"
        if resumed is False:
            return "new_connection_new_tls_session"
        return "new_connection_unknown_resumption"
    if previous is None or not obs.get("http_trace_observed"):
        return "insufficient_evidence"
    a, b = endpoint_key(previous), endpoint_key(obs)
    if a is None or b is None:
        return "insufficient_evidence"
    if a != b:
        return "insufficient_evidence"
    if previous.get("server_closed_connection"):
        return "insufficient_evidence"
    return "reused_connection"


def valid_baseline(base: dict[str, Any]) -> bool:
    """A window may begin on a newly established or an already reused connection."""
    if (
        endpoint_key(base) is None
        or not base.get("server_instance")
        or base.get("server_generation") is None
    ):
        return False
    tcp = base.get("tcp_connections_started")
    tls = base.get("tls_handshakes_started")
    if tcp == 1 and tls == 1 and base.get("tls_handshakes_completed") == 1:
        return base.get("connection_classification") in (
            "new_connection_new_tls_session",
            "new_connection_resumed_tls_session",
            "new_connection_unknown_resumption",
            "automatic_reconnection",
        )
    return (
        tcp == 0 and tls == 0
        and base.get("connection_classification") == "reused_connection"
        and bool(base.get("http_trace_observed"))
    )


def continuity(requests: list[dict[str, Any]]) -> bool | None:
    """Confirm continuity only across every request, including keep-alive probes."""
    if len(requests) < 2:
        return None
    base = requests[0]
    key = endpoint_key(base)
    unknown = not valid_baseline(base)
    fields = ("server_instance", "server_generation", "local_address",
              "remote_address", "socket_inode")
    known = {field: base.get(field) for field in fields}
    for previous, current in zip(requests, requests[1:]):
        if (
            current.get("tcp_connections_started", 0)
            or current.get("tls_handshakes_started", 0)
            or current.get("connection_classification") == "automatic_reconnection"
        ):
            return False
        for field in fields:
            before, after = known[field], current.get(field)
            if before is None and after is not None:
                known[field] = after
            if before is None or after is None:
                unknown = True
            elif (
                list(before) != list(after)
                if field in ("local_address", "remote_address") else before != after
            ):
                return False
        current_key = endpoint_key(current)
        if (
            key is not None and current_key is not None
            and base.get("transport_id") and current.get("transport_id")
            and base["transport_id"] != current["transport_id"]
        ):
            return False
        if key is not None and current_key is not None and current_key != key:
            return False
        a, b = previous.get("connection_id"), current.get("connection_id")
        if a and b and a != b:
            return False
        if (
            current_key is None
            or current.get("connection_classification") != "reused_connection"
            or previous.get("server_closed_connection")
            or current.get("tcp_connections_started") is None
            or current.get("tls_handshakes_started") is None
        ):
            unknown = True
    return None if unknown else True


def continuity_label(value: bool | None) -> str:
    if value is True:
        return "confirmed"
    if value is False:
        return "reconnection_observed"
    return "insufficient_evidence"


# Each window is (name, client, first step, last step, role).
WINDOWS = {
    "A": (
        ("A5_A8", "subject", "A5", "A8", "critical"),
        ("A8_A11", "subject", "A8", "A11", "critical"),
        ("A4_A11", "subject", "A4", "A11", "global"),
        ("A4_A5", "subject", "A4", "A5", "baseline"),
        ("A_control", "control", "A5_control", "A11_control", "control"),
    ),
    "B": (
        ("B6_B10", "subject", "B6", "B10", "critical"),
        ("B_global", "subject", "B3_register_subject", None, "global"),
        ("B_control", "control", "B6_control", "B12_control", "control"),
    ),
    "C": (
        ("C3_C7", "subject", "C3", "C7", "critical"),
        ("C_global", "subject", "C3", None, "global"),
        ("C_control", "control", "C4_control", "C9_control", "control"),
    ),
}
STEP_WINDOWS = {
    "A5": "A4_A5", "A8": "A5_A8", "A11": "A8_A11",
    "B10": "B6_B10", "C7": "C3_C7",
}
FIELDS.extend(
    f"continuity_{name}"
    for scenario_windows in WINDOWS.values()
    for name, _, _, _, _ in scenario_windows
)


def error_chain(exc: BaseException | None, extra: list[BaseException] | None = None) -> list[BaseException]:
    result: list[BaseException] = []
    pending = ([exc] if exc is not None else []) + list(extra or [])
    while pending:
        item = pending.pop(0)
        if any(item is seen for seen in result):
            continue
        result.append(item)
        pending.extend(e for e in (item.__cause__, item.__context__) if e is not None)
    return result


def outcome(
    *, status: int | None = None, errors: list[dict[str, Any]] | None = None,
    server_running: bool | None = None, server_ready: bool | None = None,
) -> str:
    if status is not None:
        if status in (401, 403):
            return "http_authorization_denied"
        if status >= 500:
            return "http_server_error"
        if 200 <= status < 300:
            return "ok"
        return "http_error"
    errors = errors or []
    text = " ".join(
        f"{e.get('type', '')} {e.get('message', '')} {e.get('reason', '')}" for e in errors
    ).lower()
    if "certificate_revoked" in text or "certificate revoked" in text:
        return "certificate_revoked"
    if any(t in text for t in ("unable to get certificate crl", "crl_has_expired",
                               "crl has expired", "unknown_ca", "unknown ca",
                               "unable to get local issuer")):
        return "pki_configuration_error"
    if any(e.get("certificate_error") for e in errors) or any(
        t in text for t in ("certificate_unknown", "certificate unknown", "bad_certificate",
                            "bad certificate", "certificate_required", "certificate required",
                            "certificate_expired", "certificate expired", "sslcertverificationerror")
    ):
        return "certificate_error"
    if server_running is False or server_ready is False:
        return "server_unavailable"
    if any(e.get("errno") == 111 for e in errors) or "connection refused" in text:
        return "connection_refused"
    if "timeout" in text or "timed out" in text:
        return "timeout"
    if errors:
        return "transport_error"
    return "insufficient_evidence"


def sas_item(obs: dict[str, Any], operation: str) -> dict[str, Any]:
    body = obs.get("body")
    if isinstance(body, dict):
        items = body.get(f"{operation}Response")
        if isinstance(items, list) and items and isinstance(items[0], dict):
            return items[0]
    return {}


def sas_ok(obs: dict[str, Any], code: int = 0) -> bool:
    return obs.get("http_status") == 200 and obs.get("sas_response_code") == code


def peer_ok(obs: dict[str, Any], fingerprint: str) -> bool:
    body = obs.get("body")
    return (
        obs.get("http_status") == 200 and isinstance(body, dict)
        and str(body.get("peerCertificateHash", "")).upper() == fingerprint.upper()
    )


def peer_denied(obs: dict[str, Any]) -> bool:
    body = obs.get("body")
    return (
        obs.get("http_status") == 403 and isinstance(body, dict)
        and body.get("detail") == "Peer SAS not authorized"
    )


def pal_bound(grant: dict[str, Any] | None, pal_id: str, cbsd_id: str) -> bool:
    return bool(
        grant and grant.get("channel_type") == "PAL"
        and grant.get("authorization_source_type") == "PAL"
        and grant.get("authorization_source_id") == pal_id
        and grant.get("cbsd_id") == cbsd_id
    )


def parse_time(value: str) -> datetime:
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return parsed.replace(tzinfo=timezone.utc) if parsed.tzinfo is None else parsed


def remaining_validity(grant: dict[str, Any], at: str | None = None) -> dict[str, float | None]:
    now = parse_time(at) if at else datetime.now(timezone.utc)
    return {
        field: (parse_time(grant[field]) - now).total_seconds() if grant.get(field) else None
        for field in ("grant_expire_time", "transmit_expire_time", "authorization_expires_at")
    }


def termination_phase(before: dict, after_update: dict, after_heartbeat: dict) -> str:
    if before.get("terminated"):
        return "before_intervention"
    if after_update.get("terminated"):
        return "during_pal_update"
    if after_heartbeat.get("terminated"):
        return "during_subsequent_heartbeat"
    return "not_terminated"


def grant_termination_kind(grant: dict[str, Any]) -> str:
    if not grant.get("terminated"):
        return "not_terminated"
    reason = grant.get("termination_reason")
    if reason == "AUTHORIZATION_REVOKED":
        return "revocation"
    if reason == "AUTHORIZATION_EXPIRED":
        return "expiration"
    return "other_termination"


def validate_pki(certs: Path, certificates: dict[str, Any]) -> dict[str, Any]:
    """Validate laboratory PKI files without recording private material."""
    def fail(message: str) -> None:
        raise Stop("preparation_failure", f"laboratory PKI validation failed: {message}")

    def public_bytes(key: Any) -> bytes:
        return key.public_bytes(
            serialization.Encoding.DER, serialization.PublicFormat.SubjectPublicKeyInfo,
        )

    now = datetime.now(timezone.utc)
    loaded: dict[str, x509.Certificate] = {}
    names = ("ca", "server", "client", "control", "domain_proxy")
    for name in names:
        path = certs / f"{name}.cert"
        try:
            data = path.read_bytes()
            if b"-----BEGIN CERTIFICATE-----" not in data:
                raise ValueError("not PEM")
            cert = x509.load_pem_x509_certificate(data)
        except (OSError, ValueError):
            fail(f"{name}.cert is missing or is not a readable PEM certificate")
        if not cert.not_valid_before_utc <= now < cert.not_valid_after_utc:
            fail(f"{name}.cert is outside its validity period")
        loaded[name] = cert

    ca = loaded["ca"]
    role_sas = x509.ObjectIdentifier("1.3.6.1.4.1.46609.1.1.1")
    role_zone = x509.ObjectIdentifier("1.3.6.1.4.1.46609.1.2")
    for name, cert in loaded.items():
        try:
            cert.verify_directly_issued_by(ca)
        except Exception:  # noqa: BLE001
            fail(f"{name}.cert was not issued by the laboratory CA")
        try:
            constraints = cert.extensions.get_extension_for_class(x509.BasicConstraints).value
            if name == "ca":
                purpose_ok = constraints.ca
            else:
                usage = cert.extensions.get_extension_for_class(x509.ExtendedKeyUsage).value
                expected = (
                    ExtendedKeyUsageOID.SERVER_AUTH if name == "server"
                    else ExtendedKeyUsageOID.CLIENT_AUTH
                )
                purpose_ok = not constraints.ca and expected in usage
                if name != "server":
                    policies = {
                        p.policy_identifier for p in
                        cert.extensions.get_extension_for_class(x509.CertificatePolicies).value
                    }
                    purpose_ok = purpose_ok and role_sas in policies and role_zone not in policies
        except x509.ExtensionNotFound:
            purpose_ok = False
        if not purpose_ok:
            fail(f"{name}.cert has an inappropriate purpose")

        recorded = certificates.get(name) or {}
        sha1 = ":".join(f"{b:02X}" for b in cert.fingerprint(hashes.SHA1()))
        if (
            recorded.get("sha256") != cert_sha256_fingerprint(certs / f"{name}.cert")
            or recorded.get("sha1") != sha1
        ):
            fail(f"recorded fingerprint differs for {name}.cert")

    for name in ("server", "client", "control", "domain_proxy"):
        path = certs / f"{name}.key"
        try:
            data = path.read_bytes()
            if not re.search(rb"-----BEGIN (?:RSA |EC |ENCRYPTED )?PRIVATE KEY-----", data):
                raise ValueError("not a private key")
            key = serialization.load_pem_private_key(data, password=None)
            matches = public_bytes(key.public_key()) == public_bytes(loaded[name].public_key())
            mode = path.stat().st_mode & 0o777
        except (OSError, ValueError, TypeError):
            fail(f"{name}.key is missing or is not a readable PEM private key")
        if not matches:
            fail(f"{name}.key does not match {name}.cert")
        if mode & 0o077:
            fail(f"{name}.key permissions are not restricted")

    if certs.stat().st_mode & 0o077:
        fail("temporary certificate directory permissions are not restricted")

    crl_path = certs / "crl" / "ca.crl.pem"
    try:
        data = crl_path.read_bytes()
        if b"-----BEGIN X509 CRL-----" not in data:
            raise ValueError("not PEM")
        crl = x509.load_pem_x509_crl(data)
        crl_ok = (
            crl.issuer == ca.subject
            and crl.is_signature_valid(ca.public_key())
            and crl.last_update_utc <= now
            and crl.next_update_utc is not None and now < crl.next_update_utc
            and len(crl) == 0
            and sorted(p.name for p in (certs / "crl").glob("*.crl.pem")) == ["ca.crl.pem"]
        )
    except (OSError, ValueError, TypeError):
        crl_ok = False
    if not crl_ok:
        fail("initial CRL is missing, invalid or not empty")

    admin = cert_sha256_fingerprint(certs / "domain_proxy.cert")
    if admin != (certificates.get("domain_proxy") or {}).get("sha256"):
        fail("administrative certificate fingerprint differs from the recorded fingerprint")
    if any(
        cert_sha256_fingerprint(certs / f"{name}.cert") == admin
        for name in ("ca", "server", "client", "control")
    ):
        fail("administrative certificate is not independent")

    try:
        build_mtls_context(certs)
        for name in ("client", "control"):
            _client_ctx(certs, f"{name}.cert", f"{name}.key")
        server = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        server.load_cert_chain(str(certs / "server.cert"), str(certs / "server.key"))
        server.load_verify_locations(cafile=str(certs / "ca.cert"))
        server.load_verify_locations(cafile=str(crl_path))
    except (OSError, ValueError, ssl.SSLError):
        fail("TLS contexts could not load the laboratory PKI")

    return {
        "valid": True, **stamp(),
        "checked_certificates": list(names),
        "checked_key_pairs": ["server", "client", "control", "domain_proxy"],
        "admin_certificate_sha256": admin,
        "initial_crl_sha256": sha256_file(crl_path),
    }


class Client:
    """Dedicated HTTP/1.1 client; observed reconnections are never hidden."""

    def __init__(self, lab: "Lab", name: str, identity: str | None):
        self.lab = lab
        self.name = name
        self.identity = identity
        self.logical_id = f"{lab.run_id}/{name}"
        if identity is None:
            self.ctx = _client_ctx(lab.certs, None, None)
        elif identity == "domain_proxy":
            self.ctx = build_mtls_context(lab.certs)
        else:
            self.ctx = _client_ctx(lab.certs, f"{identity}.cert", f"{identity}.key")
        limits = httpx.Limits(
            max_connections=1, max_keepalive_connections=1,
            keepalive_expiry=TIMING["client_keepalive_expiry_sec"],
        )
        transport = httpx.HTTPTransport(
            verify=self.ctx, trust_env=False, retries=0, limits=limits,
            http1=True, http2=False,
        )
        self.trace: Trace | None = None
        self.http = httpx.Client(
            base_url=lab.base, transport=transport, trust_env=False,
            timeout=TIMING["http_timeout_sec"], follow_redirects=False,
            event_hooks={"response": [self._response]},
        )
        self.history: list[dict[str, Any]] = []
        self.stream: Any = None
        self.ssl_object: Any = None
        self.tls_session: Any = None
        self.connections = 0
        self.handshakes = 0
        self.connection_id: str | None = None
        self.closed = False
        lab.clients.append(self)

    def _response(self, response: httpx.Response) -> None:
        if self.trace is not None:
            stream = response.extensions.get("network_stream")
            self.trace.capture(stream)
            obj = info(stream, "ssl_object")
            if obj is not None:
                self.trace.ssl_object = obj

    def passive_state(self) -> dict[str, Any]:
        if self.stream is None:
            return {"state": "unknown"}
        sock = info(self.stream, "socket")
        try:
            if sock is None or sock.fileno() < 0:
                return {"state": "closed"}
            readable = info(self.stream, "is_readable")
        except (OSError, ValueError):
            return {"state": "unknown"}
        if readable is True:
            return {"state": "readable_while_idle", "possible_server_close": True}
        if readable is False:
            return {"state": "open_idle"}
        return {"state": "unknown"}

    def request(
        self, step: str, method: str, path: str, body: Any = None,
        *, keepalive: bool = False,
    ) -> dict[str, Any]:
        self.pending: dict[str, Any] | None = None
        try:
            return self._request(step, method, path, body, keepalive=keepalive)
        except BaseException:
            pending = self.pending
            if pending is not None and not any(
                r is pending for r in self.lab.record["requests"]
            ):
                pending["recording_incomplete"] = True
                pending.setdefault("finished", stamp())
                pending.setdefault("outcome", outcome(status=pending.get("http_status")))
                operation = path.rsplit("/", 1)[-1]
                item = sas_item(pending, operation)
                response = item.get("response")
                if isinstance(response, dict) and pending.get("sas_response_code") is None:
                    pending["sas_response_code"] = response.get("responseCode")
                pending.setdefault("connection_classification", "insufficient_evidence")
                self.history.append(pending)
                self.lab.record["requests"].append(pending)
            raise
        finally:
            self.pending = None

    def _request(
        self, step: str, method: str, path: str, body: Any = None,
        *, keepalive: bool = False,
    ) -> dict[str, Any]:
        previous = self.history[-1] if self.history else None
        before = self.passive_state()
        trace = Trace()
        self.trace = trace
        request_id = f"{self.lab.run_id}-r{len(self.lab.record['requests']) + 1:04d}"
        obs: dict[str, Any] = {
            "request_id": request_id, "step": step, "client": self.logical_id,
            "method": method, "path": path, "keepalive_probe": keepalive,
            "server_instance": self.lab.container_id,
            "server_generation": self.lab.generation,
            "client_certificate_sha256": (
                self.lab.record.get("certificates", {}).get(self.identity, {}).get("sha256")
                if self.identity else None
            ),
            "started": stamp(), "transport_before": before,
            "http_status": None, "sas_response_code": None, "body": None,
        }
        self.pending = obs
        if previous:
            obs["idle_sec"] = obs["started"]["monotonic_sec"] - previous["finished"]["monotonic_sec"]
        response = None
        error = None
        try:
            kwargs: dict[str, Any] = {"extensions": {"trace": trace}}
            if body is not None:
                kwargs["json"] = body
            response = self.http.request(method, path, **kwargs)
            obs["http_status"] = response.status_code
            obs["response_connection_header"] = response.headers.get("connection")
            obs["server_closed_connection"] = (
                "close" in response.headers.get("connection", "").lower()
            )
            try:
                obs["body"] = response.json()
            except ValueError:
                obs["body"] = redact(response.text[:1000])
        except httpx.HTTPError as exc:
            error = exc
        obs["finished"] = stamp()
        duration = (obs["finished"]["monotonic_sec"] - obs["started"]["monotonic_sec"]) * 1000
        obs["duration_sec"] = duration / 1000
        names = [e["event"] for e in trace.events]
        obs.update({
            "local_address": trace.transport.get("local_address"),
            "remote_address": trace.transport.get("remote_address"),
            "socket_inode": trace.transport.get("socket_inode"),
            "tcp_connections_started": names.count("connection.connect_tcp.started"),
            "tcp_connections_completed": names.count("connection.connect_tcp.complete"),
            "tls_handshakes_started": names.count("connection.start_tls.started"),
            "tls_handshakes_completed": names.count("connection.start_tls.complete"),
            "http_trace_observed": any(n.startswith("http11.") for n in names),
            "trace": trace.events,
        })
        fields = _observed_fields(trace.t, duration, response, trace.ssl_object)
        resumed = fields["tls_session_reused"]
        obs.update({
            "tls_version": fields["tls_version"] or None,
            "tls_cipher": fields["tls_cipher"] or None,
            "session_resumed": bool(resumed) if resumed != "" else None,
        })
        self.connections += obs["tcp_connections_started"]
        self.handshakes += obs["tls_handshakes_started"]
        if obs["tcp_connections_started"] or obs["tls_handshakes_started"]:
            self.connection_id = f"{self.logical_id}/c{self.connections}"
        obs["connection_classification"] = classify_connection(obs, previous)
        if obs["connection_classification"] in ("reused_connection",):
            obs["connection_id"] = previous.get("connection_id") if previous else None
        elif obs["tcp_connections_started"] or obs["tls_handshakes_started"]:
            obs["connection_id"] = self.connection_id
        else:
            obs["connection_id"] = None
        key = endpoint_key(obs)
        obs["transport_id"] = digest(list(key))[:24] if key else None
        obs["client_tcp_connections_total"] = self.connections
        obs["client_tls_handshakes_total"] = self.handshakes
        obs["new_handshake_observed"] = bool(obs["tls_handshakes_started"])
        if obs["connection_classification"] == "automatic_reconnection":
            obs["reconnection_type"] = classify_connection(obs, None)

        chain = error_chain(error, trace.exceptions)
        errors = []
        for exc in chain:
            errors.append({
                "type": type(exc).__name__, "message": redact(str(exc)),
                "reason": getattr(exc, "reason", None),
                "errno": getattr(exc, "errno", None),
                "certificate_error": isinstance(exc, ssl.SSLCertVerificationError),
            })
        obs["errors"] = errors
        running = None
        if error is not None:
            try:
                running = self.lab.state()["running"]
            except Exception:  # noqa: BLE001
                running = None
        obs["server_running_after_error"] = running
        obs["outcome"] = outcome(
            status=obs["http_status"], errors=errors, server_running=running,
        )
        operation = path.rsplit("/", 1)[-1]
        item = sas_item(obs, operation)
        response_code = (item.get("response") or {}).get("responseCode")
        obs["sas_response_code"] = response_code
        if obs["http_status"] == 200 and isinstance(obs["body"], dict):
            obs["peer_identity"] = obs["body"].get("peerCertificateHash")
        if trace.stream is not None:
            self.stream = trace.stream
        if trace.ssl_object is not None:
            self.ssl_object = trace.ssl_object
        sock = info(self.stream, "socket")
        if isinstance(sock, ssl.SSLSocket):
            try:
                session = sock.session
                if session is not None:
                    self.tls_session = session
            except (OSError, ValueError):
                pass
        obs["transport_after"] = self.passive_state()
        self.history.append(obs)
        self.lab.record["requests"].append(obs)
        self.trace = None
        return obs

    def close(self) -> None:
        if not self.closed:
            self.closed = True
            self.http.close()


class Lab:
    def __init__(self, record: dict[str, Any], path: Path, image_id: str):
        self.record = record
        self.path = path
        self.run_id = record["run_id"]
        self.image_id = image_id
        self.name = f"sas-pmr-{self.run_id}"
        self.volume = f"sas-pmr-data-{self.run_id}"
        self.container_id: str | None = None
        self.generation = 0
        self.clients: list[Client] = []
        self.port = 0
        self.pki: Any = None
        self.certs = Path()
        self.observations: dict[str, dict[str, Any]] = {}

    @property
    def base(self) -> str:
        return f"https://127.0.0.1:{self.port}"

    def save(self) -> None:
        save_json(self.path, self.record)

    def event(self, name: str, **data: Any) -> dict[str, Any]:
        event = {"name": name, **stamp(), "server_generation": self.generation, **data}
        self.record["events"].append(event)
        self.save()
        return event

    def temp(self, path: Path | None = None) -> Path:
        p = path or Path(tempfile.mkdtemp(prefix="sas_pmr_"))
        (p / ".sas-owner").write_text(self.run_id, encoding="utf-8")
        self.record["temporary_directories"].append(str(p))
        self.save()
        return p

    def prepare_pki(self) -> None:
        from tests import test_tls_persistent_revocation as fixture

        fixture.NOW = datetime.now(timezone.utc)
        self.pki = fixture.Pki()
        self.certs = self.temp(self.pki.dir)
        for name in ("control", "domain_proxy"):
            key = fixture._key()
            cert = fixture._cert(
                name, key, self.pki.ca, self.pki.ca_key,
                eku=[ExtendedKeyUsageOID.CLIENT_AUTH], policy=fixture.ROLE_SAS,
            )
            (self.certs / f"{name}.cert").write_bytes(fixture._pem(cert))
            fd = os.open(
                self.certs / f"{name}.key",
                os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600,
            )
            with os.fdopen(fd, "wb") as fh:
                fh.write(fixture._pem(key))
        self.certs.chmod(0o700)
        for key_path in self.certs.glob("*.key"):
            key_path.chmod(0o600)

        now = datetime.now(timezone.utc)
        certificates = {}
        for name in ("ca", "server", "client", "control", "domain_proxy"):
            path = self.certs / f"{name}.cert"
            cert = x509.load_pem_x509_certificate(path.read_bytes())
            if not cert.not_valid_before_utc <= now < cert.not_valid_after_utc:
                raise Stop("preparation_failure", f"laboratory certificate {name} is not valid")
            if name != "ca":
                cert.verify_directly_issued_by(self.pki.ca)
            certificates[name] = {
                "sha256": cert_sha256_fingerprint(path),
                "sha1": ":".join(
                    f"{b:02X}" for b in cert.fingerprint(hashes.SHA1())
                ),
                "serial_number": str(cert.serial_number),
                "subject": cert.subject.rfc4514_string(),
                "issuer": cert.issuer.rfc4514_string(),
                "not_before": cert.not_valid_before_utc.isoformat(),
                "not_after": cert.not_valid_after_utc.isoformat(),
            }
        self.record["certificates"] = certificates
        crl = self.crl_info()
        if not crl["valid"] or crl["revoked_serials"]:
            raise Stop("preparation_failure", "initial laboratory CRL is invalid")
        self.record["crls"] = {"initial": crl}
        self.record["pki_validation"] = validate_pki(self.certs, certificates)

    def fp(self, identity: str) -> str:
        return self.record["certificates"][identity]["sha1"]

    def crl_info(self) -> dict[str, Any]:
        path = self.certs / "crl" / "ca.crl.pem"
        crl = x509.load_pem_x509_crl(path.read_bytes())
        now = datetime.now(timezone.utc)
        valid = (
            crl.issuer == self.pki.ca.subject
            and crl.is_signature_valid(self.pki.ca.public_key())
            and crl.last_update_utc <= now
            and crl.next_update_utc is not None and now < crl.next_update_utc
        )
        return {
            "sha256": sha256_file(path), "issuer": crl.issuer.rfc4514_string(),
            "last_update": crl.last_update_utc.isoformat(),
            "next_update": crl.next_update_utc.isoformat() if crl.next_update_utc else None,
            "revoked_serials": [str(r.serial_number) for r in crl],
            "valid": bool(valid),
        }

    def inspect(self) -> dict[str, Any]:
        data = json.loads(docker("inspect", self.name).stdout)[0]
        if ((data.get("Config") or {}).get("Labels") or {}).get(LABEL) != self.run_id:
            raise Stop("harness_failure", "container ownership mismatch")
        return data

    def state(self) -> dict[str, Any]:
        data = self.inspect()
        state = data["State"]
        return {
            "container_id": data["Id"], "image_id": data["Image"],
            "running": state["Running"], "pid": state.get("Pid"),
            "started_at": state.get("StartedAt"),
            "restart_count": data.get("RestartCount"),
            "exit_code": state.get("ExitCode"),
        }

    def container_crl(self) -> str:
        return docker(
            "exec", self.name, "sha256sum", "/app/src/harness/certs/crl/ca.crl.pem",
        ).stdout.split()[0]

    def start(self) -> None:
        self.record["pki_validation"] = validate_pki(
            self.certs, self.record.get("certificates") or {},
        )
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.bind(("127.0.0.1", 0))
            self.port = s.getsockname()[1]
        docker("volume", "create", "--label", f"{LABEL}={self.run_id}", self.volume)
        self.generation = 1
        env = {
            "SAS_TLS_CLIENT_AUTH": "required",
            "DATABASE_URL": "",
            "SAS_ADMIN_CERT_SHA256": self.record["certificates"]["domain_proxy"]["sha256"],
        }
        self.record["configuration"] = {
            "image_id": self.image_id, "band_profile": "cbrs_winnforum",
            "environment": env, "database_path": "/data/sas_mvp.db",
            "data_volume": self.volume, "host": "127.0.0.1", "port": self.port,
            "timing": TIMING, "pal_wait_sec": self.record.get("pal_wait_sec"),
        }
        self.save()
        self.container_id = docker_run(DockerRunSpec(
            image=self.image_id, name=self.name, host_port=self.port,
            certs_dir=self.certs, database_path="/data/sas_mvp.db",
            band_profile="cbrs_winnforum", extra_env=env,
            data_volume=self.volume, labels={LABEL: self.run_id},
            remove_existing=False, publish_host="127.0.0.1",
        ))
        self.ready()
        state = self.state()
        if state["image_id"] != self.image_id:
            raise Stop("preparation_failure", "running container image differs from frozen image")
        paths = [f"/app/sas-agent/{p}" for p in CORE_FILES]
        lines = docker("exec", self.name, "sha256sum", *paths).stdout.splitlines()
        actual = {line.split()[1]: line.split()[0] for line in lines if len(line.split()) == 2}
        mismatches = [
            p for p in CORE_FILES if actual.get(f"/app/sas-agent/{p}") != sha256_file(ROOT / p)
        ]
        self.record["image_source_verification"] = {
            "files": actual, "mismatches": mismatches,
        }
        if mismatches:
            raise Stop("preparation_failure", f"image source differs from host: {mismatches}")
        self.record_generation()
        initial = self.db()
        if any(initial[t] for t in ("peer_sas", "cbsds", "grants", "pal_records")):
            raise Stop("preparation_failure", "new instance contains previous experimental state")
        anonymous = Client(self, "anonymous-check", None)
        result = anonymous.request("mandatory_mtls", "GET", "/ready")
        anonymous.close()
        if result["http_status"] is not None:
            raise Stop("preparation_failure", "server accepted a client without a certificate")
        if result["outcome"] in ("timeout", "connection_refused", "server_unavailable"):
            raise Stop("preparation_failure", "mandatory mTLS check was inconclusive")

    def ready(self) -> None:
        ctx = build_mtls_context(self.certs)
        trace: dict[str, Any] = {}
        ok, polls, err = wait_http_200(f"{self.base}/ready", ctx, 90.0, trace=trace)
        self.event("readiness", ready=ok, polls=polls, error=redact(err or ""))
        if not ok:
            classification = "preparation_failure" if self.generation == 1 else "system_failure"
            raise Stop(classification, f"SAS Agent did not become ready: {err}")

    def record_generation(self) -> None:
        data = self.inspect()
        state = self.state()
        mounts = [
            {k: m.get(k) for k in ("Type", "Name", "Source", "Destination", "RW")}
            for m in data.get("Mounts", [])
        ]
        crl = self.container_crl()
        if crl != self.crl_info()["sha256"]:
            raise Stop("preparation_failure", "container CRL differs from host laboratory CRL")
        container_env = dict(
            item.split("=", 1)
            for item in ((data.get("Config") or {}).get("Env") or [])
            if "=" in item
        )
        admin = cert_sha256_fingerprint(self.certs / "domain_proxy.cert")
        if (
            container_env.get("SAS_ADMIN_CERT_SHA256") != admin
            or container_env.get("SAS_TLS_CLIENT_AUTH") != "required"
        ):
            raise Stop("preparation_failure", "container administrative or mTLS configuration differs")
        cert_mount = next(
            (m for m in mounts if m.get("Destination") == "/app/src/harness/certs"), None,
        )
        if (
            cert_mount is None or cert_mount.get("RW")
            or Path(cert_mount.get("Source") or "").resolve() != self.certs.resolve()
        ):
            raise Stop("preparation_failure", "container laboratory certificate mount differs")
        self.record["generations"].append({
            "generation": self.generation, **state, "mounts": mounts,
            "crl_sha256_available_at_startup": crl,
            "crl_evidence": (
                "CRL file visible inside the container after startup; the application "
                "loads CRLs during TLS context construction. In-memory CRL contents "
                "are not directly inspected."
            ),
            **stamp(),
        })
        self.save()

    def restart(self) -> None:
        before = self.state()
        self.inspect()
        docker("stop", "-t", "10", self.name)
        stopped = self.state()
        self.event("server_stopped", state=stopped)
        self.generation += 1
        docker("start", self.name)
        self.ready()
        self.record_generation()
        after = self.state()
        self.event(
            "server_restarted", mechanism="docker stop/start; new process builds TLS context",
            before=before, after=after,
        )
        if (
            after["container_id"] != before["container_id"]
            or after["started_at"] == before["started_at"]
            or after["image_id"] != self.image_id
        ):
            raise Stop("harness_failure", "server restart identity could not be verified")

    def db(self, remove_peer: str | None = None) -> dict[str, Any]:
        self.inspect()
        payload = {} if remove_peer is None else {"remove_peer": remove_peer}
        proc = docker(
            "exec", "-i", self.name, "python", "-c", DB_SCRIPT,
            input=json.dumps(payload), timeout=15,
        )
        return json.loads(proc.stdout)

    def snapshot(self, name: str) -> dict[str, Any]:
        data = self.db()
        self.record["snapshots"][name] = {**stamp(), "state": data}
        self.save()
        return data

    def admin(self, step: str, kind: str, body: Any) -> dict[str, Any]:
        result = self.admin_client.request(step, "POST", f"/admin/injectdata/{kind}", body)
        if result["http_status"] != 200:
            category = (
                "system_failure" if (result["http_status"] or 0) >= 500
                else "preparation_failure"
            )
            if self.record.get("measurement_started"):
                category = "system_failure"
            raise Stop(category, f"administrative operation {kind} failed: {result['outcome']}")
        return result

    def add_peer(self, identity: str, step: str) -> dict[str, Any]:
        return self.admin(step, "peer_sas", {
            "certificateHash": self.fp(identity),
            "url": f"https://{identity}.laboratory.invalid",
        })

    def observe(self, step: str, client: Client, method: str = "GET",
                path: str = "/v1.3/status", body: Any = None) -> dict[str, Any]:
        result = client.request(step, method, path, body)
        self.observations[step] = result
        self.save()
        return result

    def cleanup(self) -> list[str]:
        errors: list[str] = []
        for client in self.clients:
            try:
                client.close()
            except Exception as exc:  # noqa: BLE001
                errors.append(f"client {client.name}: {exc}")
        try:
            for container in owned_resources(self.run_id, "container"):
                logs = docker("logs", container, check=False)
                self.record["server_logs"] = redact((logs.stdout + logs.stderr)[-200000:])
        except Exception as exc:  # noqa: BLE001
            self.record["server_log_error"] = str(exc)
        errors.extend(remove_owned(self.run_id))
        # Preserve mounted files if a container could not be removed.
        if not any(e.startswith("container") for e in errors):
            for path in self.record["temporary_directories"]:
                try:
                    remove_temp(path, self.run_id)
                except Exception as exc:  # noqa: BLE001
                    errors.append(str(exc))
        return errors


def peers(state: dict[str, Any]) -> set[str]:
    return {str(p["certificate_hash"]).upper() for p in state["peer_sas"]}


def find(rows: list[dict[str, Any]], field: str, value: Any) -> dict[str, Any]:
    return next((r for r in rows if r.get(field) == value), {})


def require_prepared(lab: Lab, condition: bool, message: str) -> None:
    if not condition:
        failures = [
            o for o in lab.record["requests"]
            if (o.get("http_status") or 0) >= 500
        ]
        raise Stop("system_failure" if failures else "preparation_failure", message)


def add_row(
    lab: Lab, step: str, expected: Any, *, before: Any = None, after: Any = None,
    grant: dict[str, Any] | None = None, control: dict[str, Any] | None = None,
    baseline: str | None = None,
) -> None:
    obs = lab.observations.get(step, {})
    same = None
    if baseline and obs:
        client = next(
            (c for c in lab.clients if c.logical_id == obs["client"]), None,
        )
        if client:
            history = client.history
            start = next(
                (i for i, r in enumerate(history) if r["step"] == baseline), None,
            )
            end = next(
                (i for i, r in enumerate(history) if r["request_id"] == obs["request_id"]),
                None,
            )
            if start is not None and end is not None:
                same = continuity(history[start:end + 1])
    change = lab.record.get("change", {})
    lab.record["rows"].append({
        "scenario": lab.record["scenario"], "repetition": lab.record["repetition"],
        "run_id": lab.run_id, "step": step,
        "change_event": change.get("name"),
        "state_before": before, "state_after": after,
        "same_connection_confirmed": same,
        "connection_classification": obs.get("connection_classification"),
        "new_handshake_observed": obs.get("new_handshake_observed"),
        "session_resumption": obs.get("session_resumed"),
        "http_status": obs.get("http_status"),
        "sas_response_code": obs.get("sas_response_code"),
        "grant_state": grant,
        "positive_control": (
            {k: control.get(k) for k in (
                "http_status", "sas_response_code", "outcome", "connection_classification",
            )} if control else None
        ),
        "expected_result": expected,
        "observed_result": {
            k: obs.get(k) for k in ("outcome", "http_status", "sas_response_code")
        } if obs else None,
    })


def scenario_a(lab: Lab) -> None:
    lab.add_peer("client", "A2_add_peer")
    lab.add_peer("control", "A2_add_control")
    subject_fp, control_fp = lab.fp("client"), lab.fp("control")
    initial = lab.snapshot("initial")
    require_prepared(lab, peers(initial) == {subject_fp, control_fp}, "peer provisioning failed")

    subject = Client(lab, "subject", "client")
    control = Client(lab, "control", "control")
    a4 = lab.observe("A4", subject)
    a5 = lab.observe("A5", subject)
    c0 = lab.observe("A5_control", control)
    require_prepared(
        lab, peer_ok(a4, subject_fp) and peer_ok(c0, control_fp),
        "initial SAS-SAS authorization failed",
    )
    lab.record["measurement_started"] = True

    before = lab.snapshot("before_change")
    started = stamp()
    lab.record["change"] = {
        "name": "peer_sas_removed", "started": started, "persisted": None,
    }
    lab.save()
    removal = lab.db(remove_peer=subject_fp)
    finished = stamp()
    after = lab.snapshot("after_change")
    persisted = (
        removal["deleted"] == 1 and peers(after) == {control_fp}
        and all(after[t] == before[t] for t in before if t != "peer_sas")
    )
    lab.record["change"] = {
        "name": "peer_sas_removed",
        "mechanism": "controlled selective SQLite DELETE in the owned disposable instance",
        "reason": "existing administrative API provides no selective peer removal",
        "started": started, "finished": finished, "persisted": persisted,
    }
    lab.event("peer_sas_removed", persisted=persisted)

    a8 = lab.observe("A8", subject)
    lab.record["first_decision_after_change"] = {
        "request_id": a8["request_id"], "started": a8["started"], "finished": a8["finished"],
        "seconds_since_change_completed": (
            a8["finished"]["monotonic_sec"] - finished["monotonic_sec"]
        ),
    }
    c1 = lab.observe("A9_control", control)

    restored_start = stamp()
    lab.add_peer("client", "A10_restore_peer")
    restored = lab.snapshot("after_restore")
    restored_ok = peers(restored) == {subject_fp, control_fp}
    lab.event("peer_sas_restored", mechanism="POST /admin/injectdata/peer_sas",
              intervention_started=restored_start, persisted=restored_ok)
    lab.record["original_connection_before_restore_request"] = subject.passive_state()
    a11 = lab.observe("A11", subject)
    c2 = lab.observe("A11_control", control)

    lab.record["checks"] = {
        "control_before_change": peer_ok(a5, subject_fp),
        "removal_persisted": persisted,
        "removed_peer_denied": peer_denied(a8),
        "restoration_persisted": restored_ok,
        "restored_peer_authorized": peer_ok(a11, subject_fp),
        "positive_control": all(peer_ok(c, control_fp) for c in (c0, c1, c2)),
    }
    lab.record["continuity"] = continuity(subject.history)
    add_row(lab, "A4", "HTTP 200", after=sorted(peers(initial)), control=c0)
    add_row(lab, "A5", "HTTP 200", baseline="A4", control=c0)
    add_row(lab, "A8", "HTTP 403 Peer SAS not authorized",
            before=sorted(peers(before)), after=sorted(peers(after)),
            baseline="A5", control=c1)
    add_row(lab, "A11", "HTTP 200", before=sorted(peers(after)),
            after=sorted(peers(restored)), baseline="A8", control=c2)


def pal_record(pal_id: str, user: str, low: int, expiration: str) -> dict[str, Any]:
    return {
        "palId": pal_id, "userId": user, "licenseStatus": "VALID",
        "license": {"licenseExpiration": expiration},
        "channelAssignment": {"primaryAssignment": {
            "lowFrequency": low, "highFrequency": low + 10_000_000,
        }},
    }


def ppa_zone(pal_id: str, cbsd_id: str) -> dict[str, Any]:
    return {"record": {
        "usage": "PPA",
        "ppaInfo": {"palId": [pal_id], "cbsdReferenceId": [cbsd_id]},
        "zone": {"type": "FeatureCollection", "features": [{
            "type": "Feature",
            "geometry": {"type": "Polygon", "coordinates": [[
                [-123.0, 36.0], [-121.0, 36.0], [-121.0, 38.0],
                [-123.0, 38.0], [-123.0, 36.0],
            ]]},
            "properties": {},
        }]},
    }}


def heartbeat(lab: Lab, step: str, client: Client, device: dict, state: str) -> dict:
    return lab.observe(step, client, "POST", "/v1.2/heartbeat", {
        "heartbeatRequest": [{
            "cbsdId": device["cbsd_id"], "grantId": device["grant_id"],
            "operationState": state,
        }],
    })


def pal_state(state: dict, device: dict) -> dict[str, Any]:
    return {
        "grant": find(state["grants"], "grant_id", device["grant_id"]),
        "pal": find(state["pal_records"], "pal_id", device["pal_id"]),
        "authorization": next((
            a for a in state["authorization_sources"]
            if a["source_type"] == "PAL" and a["source_id"] == device["pal_id"]
        ), {}),
    }


def scenario_b(lab: Lab) -> None:
    expiration = (datetime.now(timezone.utc) + timedelta(days=30)).strftime(
        "%Y-%m-%dT%H:%M:%SZ"
    )
    lab.admin("B2_fcc", "fcc_id", {"fccId": "pmr_fcc", "fccMaxEirp": 47})
    devices: dict[str, dict[str, Any]] = {}
    clients = {
        "subject": Client(lab, "subject", "client"),
        "control": Client(lab, "control", "control"),
    }
    for index, name in enumerate(("subject", "control")):
        user = f"pmr_{name}"
        pal_id = f"pal/pmr/{lab.run_id}/{name}"
        low = 3_550_000_000 + index * 10_000_000
        lab.admin(f"B2_user_{name}", "user_id", {"userId": user})
        pal = pal_record(pal_id, user, low, expiration)
        lab.admin(f"B2_pal_{name}", "pal_database_record", pal)
        reg = lab.observe(f"B3_register_{name}", clients[name], "POST", "/v1.2/registration", {
            "registrationRequest": [{
                "userId": user, "fccId": "pmr_fcc",
                "cbsdSerialNumber": f"{lab.run_id}_{name}",
                "cbsdCategory": "A", "airInterface": {"radioTechnology": "E_UTRA"},
                "installationParam": {
                    "latitude": 37.0, "longitude": -122.0, "height": 6.0,
                    "heightType": "AGL", "indoorDeployment": True, "antennaGain": 0,
                },
            }],
        })
        cbsd_id = sas_item(reg, "registration").get("cbsdId")
        require_prepared(lab, sas_ok(reg) and bool(cbsd_id), f"{name} registration failed")
        lab.admin(f"B3_ppa_{name}", "zone", ppa_zone(pal_id, cbsd_id))
        grant = lab.observe(f"B4_grant_{name}", clients[name], "POST", "/v1.2/grant", {
            "grantRequest": [{
                "cbsdId": cbsd_id,
                "operationParam": {
                    "maxEirp": 20.0,
                    "operationFrequencyRange": {
                        "lowFrequency": low, "highFrequency": low + 10_000_000,
                    },
                },
            }],
        })
        item = sas_item(grant, "grant")
        grant_id = item.get("grantId")
        require_prepared(lab, sas_ok(grant) and bool(grant_id), f"{name} grant failed")
        device = {
            "cbsd_id": cbsd_id, "grant_id": grant_id, "pal_id": pal_id,
            "pal": pal, "low": low,
        }
        devices[name] = device
        stored = pal_state(lab.db(), device)
        require_prepared(
            lab, pal_bound(stored["grant"], pal_id, cbsd_id)
            and item.get("channelType") == "PAL",
            f"{name} grant is not derived from the requested PAL",
        )
    lab.record["devices"] = {
        name: {k: v for k, v in d.items() if k != "pal"} for name, d in devices.items()
    }
    subject, control = clients["subject"], clients["control"]
    ds, dc = devices["subject"], devices["control"]

    c0 = heartbeat(lab, "B6_control", control, dc, "GRANTED")
    b6 = heartbeat(lab, "B6", subject, ds, "GRANTED")
    initial = lab.snapshot("initial_heartbeat")
    s0, k0 = pal_state(initial, ds), pal_state(initial, dc)
    require_prepared(
        lab, sas_ok(b6) and sas_ok(c0)
        and bool(s0["grant"].get("authorized")) and not s0["grant"].get("terminated")
        and bool(k0["grant"].get("authorized")) and not k0["grant"].get("terminated"),
        "initial PAL heartbeat did not authorize both grants",
    )
    hb = sas_item(b6, "heartbeat")
    lab.record["heartbeat_timing"] = {
        "heartbeat_interval_sec": hb.get("heartbeatInterval"),
        "transmit_expire_time": hb.get("transmitExpireTime"),
        "grant_expire_time": s0["grant"].get("grant_expire_time"),
        "initial_remaining_sec": remaining_validity(s0["grant"]),
        "scheduled_wait_sec": lab.record["pal_wait_sec"],
        "policy": (
            "intervention occurs before transmit expiration; intermediate Spectrum Inquiry "
            "requests preserve HTTP connections without renewing or changing grants"
        ),
    }
    lab.record["measurement_started"] = True

    wait = float(lab.record["pal_wait_sec"])
    deadline = b6["finished"]["monotonic_sec"] + wait
    while time.monotonic() < deadline:
        time.sleep(min(TIMING["keepalive_probe_interval_sec"],
                       max(0.0, deadline - time.monotonic())))
        if time.monotonic() >= deadline:
            break
        for name in ("subject", "control"):
            d = devices[name]
            probe = clients[name].request(
                f"B7_keepalive_{name}", "POST", "/v1.2/spectrumInquiry",
                {"spectrumInquiryRequest": [{
                    "cbsdId": d["cbsd_id"],
                    "inquiredSpectrum": [{
                        "lowFrequency": d["low"], "highFrequency": d["low"] + 10_000_000,
                    }],
                }]},
                keepalive=True,
            )
            if not sas_ok(probe):
                lab.record.setdefault("confounders", []).append("keepalive_probe_failed")
            lab.save()

    before = lab.snapshot("before_change")
    sb, cb = pal_state(before, ds), pal_state(before, dc)
    if sb != s0 or cb != k0:
        lab.record.setdefault("confounders", []).append("state_changed_before_intervention")
    remaining = remaining_validity(sb["grant"])
    if any(v is None or v < TIMING["minimum_remaining_validity_sec"] for v in remaining.values()):
        lab.record.setdefault("confounders", []).append("insufficient_validity_before_intervention")

    revoked = copy.deepcopy(ds["pal"])
    revoked["licenseStatus"] = "REVOKED"
    started = stamp()
    at_intervention = remaining_validity(sb["grant"], started["utc"])
    if any(v is not None and v <= 0 for v in at_intervention.values()):
        confounders = lab.record.setdefault("confounders", [])
        if "natural_expiration_before_intervention" not in confounders:
            confounders.append("natural_expiration_before_intervention")
    lab.record["heartbeat_timing"].update({
        "server_heartbeat_interval_sec": hb.get("heartbeatInterval"),
        "intervention": started,
        "remaining_before_intervention_sec": at_intervention,
    })
    lab.record["change"] = {
        "name": "pal_revoked",
        "mechanism": "POST /admin/injectdata/pal_database_record",
        "started": started, "pal_id": ds["pal_id"],
        "license_expiration_unchanged": expiration,
    }
    lab.save()
    admin_result = lab.admin("B8_revoke_pal", "pal_database_record", revoked)
    updated = lab.snapshot("after_change")
    su, cu = pal_state(updated, ds), pal_state(updated, dc)
    persisted = (
        su["pal"].get("license_status") == "REVOKED"
        and su["authorization"].get("status") == "REVOKED"
    )
    lab.record["change"].update({
        "finished": admin_result["finished"], "persisted": persisted,
        "duration_sec": admin_result["finished"]["monotonic_sec"] - started["monotonic_sec"],
    })
    lab.event("pal_revoked", persisted=persisted)

    b10 = heartbeat(lab, "B10", subject, ds, "AUTHORIZED")
    timing = heartbeat_timing(lab.record)
    lab.record["heartbeat_timing"].update(timing)
    b10["experimental_request"] = timing["second_heartbeat_type"]
    lab.save()
    final = lab.snapshot("after_heartbeat")
    sf = pal_state(final, ds)
    c1 = heartbeat(lab, "B12_control", control, dc, "AUTHORIZED")
    controlled = pal_state(lab.snapshot("final"), dc)

    original_remaining = remaining_validity(sb["grant"], b10["finished"]["utc"])
    if any(v is None or v <= 0 for v in original_remaining.values()):
        lab.record.setdefault("confounders", []).append("original_validity_expired")
    lab.record["first_decision_after_change"] = {
        "request_id": b10["request_id"], "started": b10["started"],
        "finished": b10["finished"],
        "seconds_since_change_completed": (
            b10["finished"]["monotonic_sec"]
            - admin_result["finished"]["monotonic_sec"]
        ),
        "original_remaining_validity_sec": original_remaining,
    }
    lab.record["termination"] = {
        "phase": termination_phase(sb["grant"], su["grant"], sf["grant"]),
        "kind": grant_termination_kind(sf["grant"]),
        "reason": sf["grant"].get("termination_reason"),
    }
    lab.record["checks"] = {
        "pal_binding": pal_bound(sf["grant"], ds["pal_id"], ds["cbsd_id"]),
        "revocation_persisted": persisted,
        "heartbeat_terminated_grant": sas_ok(b10, 500),
        "grant_terminated_by_revocation": (
            grant_termination_kind(sf["grant"]) == "revocation"
            and not sf["grant"].get("authorized")
        ),
        "positive_control": (
            sas_ok(c1) and pal_bound(controlled["grant"], dc["pal_id"], dc["cbsd_id"])
            and not controlled["grant"].get("terminated")
            and bool(controlled["grant"].get("authorized"))
            and controlled["authorization"].get("status") == "ACTIVE"
        ),
    }
    lab.record["continuity"] = continuity(subject.history)
    add_row(lab, "B6", {"http": 200, "sas": 0}, after=s0, grant=s0["grant"],
            control=c0, baseline="B3_register_subject")
    add_row(lab, "B10", {"http": 200, "sas": 500}, before=sb,
            after={"after_pal_update": su, "after_heartbeat": sf},
            grant=sf["grant"], control=c1, baseline="B6")


def resumption_probe(lab: Lab, subject: Client, step: str) -> dict[str, Any]:
    """Probe TLS session resumption over a new TCP connection offering the original session."""
    obs: dict[str, Any] = {
        "request_id": f"{lab.run_id}-r{len(lab.record['requests']) + 1:04d}",
        "step": step, "client": f"{lab.run_id}/{step}", "method": "GET",
        "path": "/v1.3/status", "session_resumption_probe": True,
        "server_instance": lab.container_id, "server_generation": lab.generation,
        "started": stamp(), "http_status": None, "sas_response_code": None,
        "tcp_connections_started": 0, "tls_handshakes_started": 0,
        "tls_handshakes_completed": 0, "session_resumed": None,
        "connection_classification": "insufficient_evidence",
    }
    errors: list[dict[str, Any]] = []
    try:
        sock = info(subject.stream, "socket")
        session = sock.session if isinstance(sock, ssl.SSLSocket) and sock.fileno() >= 0 else None
        if session is None:
            session = subject.tls_session
        if session is None:
            obs["unavailable_reason"] = "original TLS session unavailable"
        else:
            obs["session_offered"] = True
            obs["tcp_connections_started"] = 1
            with socket.create_connection(("127.0.0.1", lab.port), timeout=10) as raw:
                obs["local_address"] = list(raw.getsockname()[:2])
                obs["remote_address"] = list(raw.getpeername()[:2])
                obs["socket_inode"] = os.fstat(raw.fileno()).st_ino
                obs["tls_handshakes_started"] = 1
                with subject.ctx.wrap_socket(
                    raw, server_hostname="127.0.0.1", session=session,
                ) as tls:
                    obs["tls_handshakes_completed"] = 1
                    obs["session_resumed"] = bool(tls.session_reused)
                    obs["tls_version"] = tls.version()
                    cipher = tls.cipher()
                    obs["tls_cipher"] = cipher[0] if cipher else None
                    tls.sendall(
                        b"GET /v1.3/status HTTP/1.1\r\nHost: 127.0.0.1\r\n"
                        b"Connection: close\r\n\r\n"
                    )
                    response = http.client.HTTPResponse(tls)
                    response.begin()
                    obs["http_status"] = response.status
                    raw_body = response.read()
                    try:
                        obs["body"] = json.loads(raw_body)
                    except ValueError:
                        obs["body"] = redact(raw_body[:1000].decode("utf-8", "replace"))
    except (OSError, ssl.SSLError, http.client.HTTPException, ValueError) as exc:
        for item in error_chain(exc):
            errors.append({
                "type": type(item).__name__, "message": redact(str(item)),
                "reason": getattr(item, "reason", None),
                "errno": getattr(item, "errno", None),
                "certificate_error": isinstance(item, ssl.SSLCertVerificationError),
            })
    obs["finished"] = stamp()
    obs["duration_sec"] = obs["finished"]["monotonic_sec"] - obs["started"]["monotonic_sec"]
    obs["errors"] = errors
    obs["new_handshake_observed"] = bool(obs["tls_handshakes_started"])
    obs["connection_id"] = f"{obs['client']}/c1" if obs["tcp_connections_started"] else None
    obs["connection_classification"] = classify_connection(obs, None)
    running = None
    if errors:
        try:
            running = lab.state()["running"]
        except Exception:  # noqa: BLE001
            pass
    obs["outcome"] = outcome(status=obs["http_status"], errors=errors, server_running=running)
    lab.record["requests"].append(obs)
    lab.observations[step] = obs
    lab.save()
    return obs


def scenario_c(lab: Lab) -> None:
    lab.add_peer("client", "C1_add_peer")
    lab.add_peer("control", "C1_add_control")
    subject = Client(lab, "subject", "client")
    control = Client(lab, "control", "control")
    c3 = lab.observe("C3", subject)
    c4 = lab.observe("C4_control", control)
    require_prepared(
        lab, peer_ok(c3, lab.fp("client")) and peer_ok(c4, lab.fp("control")),
        "initial CRL scenario connections failed",
    )
    lab.record["measurement_started"] = True
    server_before = lab.state()
    initial_crl = lab.record["crls"]["initial"]

    staging = lab.certs / ".crl-staging"
    staging.mkdir()
    original = lab.pki.crl_dir
    started = stamp()
    lab.record["change"] = {
        "name": "crl_updated", "started": started, "persisted": None,
    }
    lab.save()
    try:
        lab.pki.crl_dir = staging
        lab.pki.write_crl(revoked=True)
    finally:
        lab.pki.crl_dir = original
    os.replace(staging / "ca.crl.pem", original / "ca.crl.pem")
    finished = stamp()
    updated = lab.crl_info()
    visible = lab.container_crl()
    server_after = lab.state()
    serial = lab.record["certificates"]["client"]["serial_number"]
    persisted = (
        updated["valid"] and updated["sha256"] != initial_crl["sha256"]
        and updated["revoked_serials"] == [serial] and visible == updated["sha256"]
    )
    unchanged = all(
        server_before[k] == server_after[k]
        for k in ("container_id", "running", "pid", "started_at", "restart_count")
    )
    lab.record["crls"]["updated"] = updated
    lab.record["change"] = {
        "name": "crl_updated", "mechanism": "atomic replacement in mounted laboratory CRL directory",
        "started": started, "finished": finished, "persisted": persisted,
        "container_crl_sha256": visible, "server_process_unchanged": unchanged,
        "server_before": server_before, "server_after": server_after,
    }
    lab.event("crl_updated", persisted=persisted, server_process_unchanged=unchanged)

    c7 = lab.observe("C7", subject)
    lab.record["first_decision_after_change"] = {
        "request_id": c7["request_id"], "started": c7["started"], "finished": c7["finished"],
        "seconds_since_change_completed": c7["finished"]["monotonic_sec"] - finished["monotonic_sec"],
    }
    fresh = Client(lab, "fresh-before-restart", "client")
    c8 = lab.observe("C8", fresh)
    fresh.close()
    resumption_probe(lab, subject, "C9_resumption")
    c9_control = lab.observe("C9_control", control)

    lab.record["continuity"] = continuity(subject.history)
    lab.restart()
    lab.record["original_connection_after_restart"] = subject.passive_state()

    after = Client(lab, "fresh-after-restart", "client")
    c12 = lab.observe("C12", after)
    after.close()
    resumption_probe(lab, subject, "C12_resumption")
    final_control = Client(lab, "control-after-restart", "control")
    c13 = lab.observe("C13_control", final_control)
    final_state = lab.snapshot("final")
    peer_retained = lab.fp("client") in peers(final_state)

    def new_handshake(obs: dict) -> bool:
        return (
            obs.get("tcp_connections_started") == 1
            and obs.get("tls_handshakes_completed") == 1
            and obs.get("session_resumed") is False
        )

    lab.record["checks"] = {
        "crl_update_visible": persisted,
        "same_process_before_restart": unchanged,
        "existing_connection_still_authorized": peer_ok(c7, lab.fp("client")),
        "new_connection_before_restart_authorized": peer_ok(c8, lab.fp("client")) and new_handshake(c8),
        "updated_crl_available_to_new_generation": (
            lab.record["generations"][-1]["crl_sha256_available_at_startup"] == updated["sha256"]
        ),
        "revoked_certificate_rejected_after_restart": c12["outcome"] == "certificate_revoked",
        "positive_control": all(
            peer_ok(c, lab.fp("control")) for c in (c4, c9_control, c13)
        ),
        "application_peer_authorization_unchanged": peer_retained,
    }
    add_row(lab, "C3", "HTTP 200", after=initial_crl, control=c4)
    add_row(lab, "C7", "HTTP 200", before=initial_crl, after=updated,
            baseline="C3", control=c9_control)
    add_row(lab, "C8", "new TLS handshake; HTTP 200", before=initial_crl,
            after=updated, control=c9_control)
    add_row(lab, "C9_resumption", "TLS session resumption observation",
            control=c9_control)
    add_row(lab, "C12", "TLS certificate revoked", before=initial_crl,
            after=updated, control=c13)
    add_row(lab, "C12_resumption", "TLS session resumption observation",
            control=c13)
    add_row(lab, "C13_control", "HTTP 200", control=c13)


def connection_windows(record: dict[str, Any]) -> dict[str, dict[str, Any]]:
    result = {}
    requests = record.get("requests") or []
    for name, client, first, last, role in WINDOWS[record["scenario"]]:
        logical = f"{record.get('run_id')}/subject" if client == "subject" else (
            f"{record.get('run_id')}/control"
        )
        history = [r for r in requests if r.get("client") == logical]
        start = next((i for i, r in enumerate(history) if r.get("step") == first), None)
        end = None
        if start is not None:
            if last is None:
                end = len(history) - 1
            else:
                end = next(
                    (i for i in range(start, len(history)) if history[i].get("step") == last),
                    None,
                )
        window = history[start:end + 1] if start is not None and end is not None else []
        value = continuity(window)
        if value is True and start:
            base = history[start]
            previous = history[start - 1]
            if base.get("connection_classification") == "reused_connection":
                if (
                    endpoint_key(previous) != endpoint_key(base)
                    or previous.get("server_closed_connection")
                    or (
                        previous.get("connection_id") and base.get("connection_id")
                        and previous["connection_id"] != base["connection_id"]
                    )
                ):
                    value = None
        result[name] = {
            "role": role, "from": first,
            "to": last if last is not None else (history[-1].get("step") if history else None),
            "confirmed": value, "status": continuity_label(value),
            "complete": bool(window),
            "request_ids": [r.get("request_id") for r in window],
            "intermediate_probes": sum(bool(r.get("keepalive_probe")) for r in window[1:-1]),
        }
    return result


def snapshot_state(record: dict[str, Any], name: str) -> dict[str, Any]:
    return ((record.get("snapshots") or {}).get(name) or {}).get("state") or {}


def recorded_pal_state(record: dict[str, Any], name: str, device: dict) -> dict[str, Any]:
    state = snapshot_state(record, name)
    if not state or not device:
        return {"grant": {}, "pal": {}, "authorization": {}}
    return pal_state(state, device)


def heartbeat_timing(record: dict[str, Any]) -> dict[str, Any]:
    requests = {r["step"]: r for r in record.get("requests") or []}
    first, second = requests.get("B6"), requests.get("B10")
    change = record.get("change") or {}
    device = (record.get("devices") or {}).get("subject") or {}
    before = recorded_pal_state(record, "before_change", device) if device else {}
    initial = recorded_pal_state(record, "initial_heartbeat", device) if device else {}
    grant = before.get("grant") or initial.get("grant") or {}
    interval = (record.get("heartbeat_timing") or {}).get("heartbeat_interval_sec")
    if interval is None and first:
        interval = sas_item(first, "heartbeat").get("heartbeatInterval")

    observed = None
    if first and second and first.get("finished") and second.get("started"):
        observed = (
            second["started"]["monotonic_sec"] - first["finished"]["monotonic_sec"]
        )
    intervention = change.get("started")
    before_remaining = (record.get("heartbeat_timing") or {}).get(
        "remaining_before_intervention_sec"
    )
    if before_remaining is None and grant and intervention:
        before_remaining = remaining_validity(grant, intervention["utc"])
    decision_remaining = (
        remaining_validity(grant, second["finished"]["utc"])
        if grant and second and second.get("finished") else None
    )

    probes = {"subject": 0, "control": 0}
    active = False
    for r in record.get("requests") or []:
        if r.get("step") == "B6":
            active = True
            continue
        if r.get("step") == "B10":
            break
        if active and r.get("keepalive_probe"):
            for name in probes:
                if r.get("client") == f"{record.get('run_id')}/{name}":
                    probes[name] += 1

    def expired(values: dict | None) -> bool | None:
        if not values:
            return None
        if any(v is not None and v <= 0 for v in values.values()):
            return True
        if any(v is None for v in values.values()):
            return None
        return False

    return {
        "server_heartbeat_interval_sec": interval,
        "observed_interval_sec": observed,
        "observed_interval_definition": "end of B6 response to start of B10 request",
        "intervention": intervention,
        "intervention_finished": change.get("finished"),
        "remaining_before_intervention_sec": before_remaining,
        "remaining_at_decision_sec": decision_remaining,
        "intermediate_probes_subject": probes["subject"],
        "intermediate_probes_control": probes["control"],
        "intermediate_probes_total": sum(probes.values()),
        "expired_before_intervention": expired(before_remaining),
        "expired_at_decision": expired(decision_remaining),
        "second_heartbeat_type": (
            "early_experimental_heartbeat"
            if observed is not None and interval is not None and observed < interval
            else ("not_observed" if second is None else "experimental_heartbeat")
        ),
        "scope": "functional authorization experiment; not a WInnForum timing conformance test",
    }


def scientific_observations(record: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """Evaluate each observed decision independently, including partial executions."""
    scenario = record["scenario"]
    requests = {r["step"]: r for r in record.get("requests") or []}
    windows = connection_windows(record)
    certs = record.get("certificates") or {}
    subject = (certs.get("client") or {}).get("sha1", "")
    control = (certs.get("control") or {}).get("sha1", "")
    change = record.get("change") or {}
    result: dict[str, dict[str, Any]] = {}

    def add(step: str, expected: Any, matched: bool, reasons: list[str],
            window: str | None = None) -> None:
        obs = requests.get(step)
        if obs is None:
            return
        reasons = list(reasons)
        same = None
        if window:
            same = windows[window]["confirmed"]
            if same is not True:
                reasons.append(f"continuity {window}: {windows[window]['status']}")
        if (
            step != "C12" and obs.get("http_status") is None
            and obs.get("outcome") in (
                "timeout", "transport_error", "connection_refused",
                "server_unavailable", "insufficient_evidence",
            )
        ):
            reasons.append(f"no HTTP response at {step}: {obs.get('outcome')}")
        if (obs.get("http_status") or 0) >= 500:
            classification = "system_failure"
            reasons.append(f"HTTP server error at {step}")
        elif reasons:
            classification = "inconclusive"
        elif matched:
            classification = "expected_behavior"
        else:
            classification = "unexpected_behavior"
        result[step] = {
            "classification": classification,
            "expected": expected,
            "observed": {
                k: obs.get(k) for k in ("outcome", "http_status", "sas_response_code")
            },
            "request_id": obs.get("request_id"),
            "window": window,
            "same_connection_confirmed": same,
            "reasons": reasons,
        }

    base_reasons = [] if change.get("persisted") else [
        "intervention persistence was not confirmed"
    ]

    if scenario == "A":
        if "A8" in requests:
            reasons = list(base_reasons)
            if not subject or not peer_ok(requests.get("A5", {}), subject):
                reasons.append("authorized baseline A5 was not confirmed")
            add("A8", "HTTP 403 Peer SAS not authorized",
                peer_denied(requests["A8"]), reasons, "A5_A8")
        if "A11" in requests:
            reasons = []
            restored = snapshot_state(record, "after_restore")
            if not restored or not subject or subject not in peers(restored):
                reasons.append("restoration persistence was not confirmed")
            add("A11", "HTTP 200", bool(subject) and peer_ok(requests["A11"], subject),
                reasons, "A8_A11")

    elif scenario == "B":
        device = (record.get("devices") or {}).get("subject") or {}
        before = recorded_pal_state(record, "before_change", device) if device else {}
        updated = recorded_pal_state(record, "after_change", device) if device else {}
        final_state = snapshot_state(record, "after_heartbeat")
        final = recorded_pal_state(record, "after_heartbeat", device)
        timing = heartbeat_timing(record)
        reasons = list(base_reasons)
        if not sas_ok(requests.get("B6", {})):
            reasons.append("authorized baseline B6 was not confirmed")
        grant_before = before.get("grant") or {}
        if not device or not pal_bound(grant_before, device.get("pal_id"), device.get("cbsd_id")):
            reasons.append("PAL binding before intervention was not confirmed")
        if timing["expired_before_intervention"] is not False:
            reasons.append("validity before intervention expired or is unknown")
        if timing["expired_at_decision"] is not False:
            reasons.append("validity at subsequent decision expired or is unknown")
        reasons.extend(record.get("confounders") or [])

        if updated and updated.get("grant", {}).get("terminated"):
            kind = grant_termination_kind(updated["grant"])
            result["B8"] = {
                "classification": (
                    "expected_behavior" if kind == "revocation" and change.get("persisted")
                    and timing["expired_before_intervention"] is False
                    else "inconclusive" if (
                        timing["expired_before_intervention"] is not False
                        or not change.get("persisted")
                    )
                    else "unexpected_behavior"
                ),
                "expected": "Grant terminated during PAL update with AUTHORIZATION_REVOKED",
                "observed": {
                    "termination_phase": "during_pal_update",
                    "termination_kind": kind,
                    "termination_reason": updated["grant"].get("termination_reason"),
                },
                "window": None, "same_connection_confirmed": None, "reasons": [],
            }

        if "B10" in requests:
            hb = requests["B10"]
            final_grant = final.get("grant") or {}
            if not final_grant:
                reasons.append("Grant state after subsequent heartbeat was not collected")
            if any(
                grant_termination_kind(g) == "expiration"
                for g in (grant_before, updated.get("grant") or {}, final_grant)
            ):
                reasons.append("natural expiration observed; result cannot establish PAL revocation")
            matched = (
                sas_ok(hb, 500)
                and grant_termination_kind(final_grant) == "revocation"
                and not final_grant.get("authorized")
                and bool(device)
                and pal_bound(final_grant, device.get("pal_id"), device.get("cbsd_id"))
            )
            # An observed unexpected SAS/HTTP decision remains observable even if
            # the subsequent database snapshot could not be collected.
            if not final_grant and hb.get("http_status") is not None and not sas_ok(hb, 500):
                reasons = [
                    r for r in reasons
                    if r != "Grant state after subsequent heartbeat was not collected"
                ]
            add("B10", {"http": 200, "sas": 500}, matched, reasons, "B6_B10")

    elif scenario == "C":
        if "C7" in requests:
            reasons = list(base_reasons)
            if not change.get("server_process_unchanged"):
                reasons.append("server process changed during the CRL file update")
            if not subject or not peer_ok(requests.get("C3", {}), subject):
                reasons.append("authorized baseline C3 was not confirmed")
            add("C7", "HTTP 200", bool(subject) and peer_ok(requests["C7"], subject),
                reasons, "C3_C7")

        if "C8" in requests:
            c8 = requests["C8"]
            reasons = list(base_reasons)
            if not change.get("server_process_unchanged"):
                reasons.append("server process changed during the CRL file update")
            new = (
                c8.get("tcp_connections_started") == 1
                and c8.get("tls_handshakes_completed") == 1
            )
            if c8.get("outcome") == "ok" and (
                not new or c8.get("session_resumed") is None
            ):
                reasons.append("new TLS handshake information unavailable for C8")
            add("C8", "new TLS handshake; HTTP 200",
                bool(subject) and peer_ok(c8, subject) and new
                and c8.get("session_resumed") is False,
                reasons)

        if "C12" in requests:
            c12 = requests["C12"]
            reasons = list(base_reasons)
            generations = record.get("generations") or []
            updated_crl = ((record.get("crls") or {}).get("updated") or {}).get("sha256")
            if (
                len(generations) < 2 or not updated_crl
                or generations[-1].get("crl_sha256_available_at_startup") != updated_crl
            ):
                reasons.append("updated CRL availability for restarted server was not confirmed")
            if c12.get("outcome") not in ("certificate_revoked", "ok"):
                reasons.append(
                    "post-restart failure does not specifically demonstrate revocation: "
                    f"{c12.get('outcome')}"
                )
            add("C12", "TLS certificate revoked",
                c12.get("outcome") == "certificate_revoked", reasons)

    controls = {
        "A": ("A9_control", "A11_control"),
        "B": ("B12_control",),
        "C": ("C9_control", "C13_control"),
    }[scenario]
    for step in controls:
        if step in requests:
            obs = requests[step]
            matched = (
                sas_ok(obs) if scenario == "B"
                else bool(control) and peer_ok(obs, control)
            )
            add(step, "positive control authorized", matched, [])
    return result


CRITICAL_STEPS = {
    "A": ("A4", "A5", "A8", "A11", "A5_control", "A9_control", "A11_control"),
    "B": ("B6", "B10", "B6_control", "B12_control"),
    "C": ("C3", "C4_control", "C7", "C8", "C9_control", "C12", "C13_control"),
}
POST_INTERVENTION = {
    "A": ("A8", "A9_control", "A10_restore_peer", "A11", "A11_control"),
    "B": ("B8_revoke_pal", "B10", "B12_control"),
    "C": ("C7", "C8", "C9_resumption", "C9_control", "C12",
          "C12_resumption", "C13_control"),
}


def has_intervention_evidence(record: dict[str, Any]) -> bool:
    scenario = record.get("scenario")
    if scenario not in POST_INTERVENTION:
        return False
    steps = POST_INTERVENTION[scenario]
    requests = record.get("requests") or []
    for r in requests:
        if r.get("step") not in steps:
            continue
        if r.get("step") in ("A10_restore_peer", "B8_revoke_pal"):
            if (r.get("http_status") or 0) >= 500:
                return True
            continue
        return True
    snapshots = record.get("snapshots") or {}
    change = record.get("change") or {}
    return bool(
        change.get("persisted") or change.get("started")
        or "after_change" in snapshots
    )


def classify_run(record: dict[str, Any]) -> tuple[str, list[str]]:
    failure = record.get("failure")
    scenario = record["scenario"]
    requests = {r["step"]: r for r in record.get("requests", [])}
    detailed = any(r.get("client") for r in record.get("requests", []))
    observations = scientific_observations(record) if detailed else {}

    if failure:
        system = [
            r["step"] for r in record.get("requests", [])
            if (r.get("http_status") or 0) >= 500
            and (
                r["step"] in CRITICAL_STEPS[scenario]
                or r["step"] in POST_INTERVENTION[scenario]
            )
        ]
        if not has_intervention_evidence(record) and not system:
            return failure["classification"], [failure["message"]]
        unexpected = [
            step for step, obs in observations.items()
            if obs["classification"] == "unexpected_behavior"
        ]
        if failure["classification"] == "system_failure" or system:
            return "system_failure", [failure["message"]] + [
                f"HTTP server error at {step}" for step in system
            ] + [
                f"unexpected behavior observed at {step}" for step in unexpected
            ]
        if unexpected:
            return "unexpected_behavior", [
                f"unexpected behavior observed at {step}" for step in unexpected
            ] + [failure["message"]]
        return "inconclusive", [
            "partial observation retained after interrupted or failed execution",
            failure["message"],
        ]

    critical = CRITICAL_STEPS[scenario]
    missing = [s for s in critical if s not in requests]
    server_errors = [
        s for s in critical if s in requests and (requests[s].get("http_status") or 0) >= 500
    ]
    if server_errors:
        return "system_failure", [f"HTTP server error at {s}" for s in server_errors]
    if missing:
        return "inconclusive", [f"missing observation: {s}" for s in missing]

    reasons = list(record.get("confounders") or [])
    if detailed:
        windows = connection_windows(record)
        for name, window in windows.items():
            if window["role"] == "critical" and window["confirmed"] is not True:
                reasons.append(f"continuity {name}: {window['status']}")
    elif record.get("continuity") is not True:
        reasons.append("continuity of the original TCP/TLS connection was not confirmed")
    change = record.get("change") or {}
    if not change.get("persisted"):
        reasons.append("intervention persistence was not confirmed")
    if scenario == "C":
        if not change.get("server_process_unchanged"):
            reasons.append("server process changed during the CRL file update")
        c12 = requests["C12"]
        if c12.get("outcome") not in ("certificate_revoked", "ok"):
            reasons.append(
                f"post-restart failure does not specifically demonstrate revocation: {c12.get('outcome')}"
            )
        c8 = requests["C8"]
        if c8.get("outcome") == "ok" and c8.get("session_resumed") is None:
            reasons.append("session resumption information unavailable for new connection")
    if reasons:
        unexpected = [
            step for step, obs in observations.items()
            if obs["classification"] == "unexpected_behavior"
        ]
        if unexpected:
            return "unexpected_behavior", [
                f"unexpected behavior observed at {step}" for step in unexpected
            ] + reasons
        return "inconclusive", reasons
    checks = record.get("checks") or {}
    if not checks:
        return "inconclusive", ["no classification checks recorded"]
    different = [name for name, passed in checks.items() if not passed]
    if different:
        return "unexpected_behavior", different
    return "expected_behavior", []


def finalize_evidence(record: dict[str, Any]) -> None:
    """Derive independent execution, scientific and resume metadata."""
    scenario = record["scenario"]
    requests = {r["step"]: r for r in record.get("requests") or []}
    windows = connection_windows(record)
    observations = scientific_observations(record)
    critical = CRITICAL_STEPS[scenario]
    missing = [step for step in critical if step not in requests]
    failure = record.get("failure")

    record["connection_windows"] = windows
    record["continuity_global"] = next(
        w["confirmed"] for w in windows.values() if w["role"] == "global"
    )
    record["scientific_observations"] = observations
    if scenario == "C":
        record["new_connection_checks"] = {
            step: {
                k: requests[step].get(k) for k in (
                    "connection_classification", "tcp_connections_started",
                    "tls_handshakes_completed", "session_resumed",
                    "server_generation", "outcome", "http_status",
                )
            }
            for step in ("C8", "C9_resumption", "C12", "C12_resumption", "C13_control")
            if step in requests
        }
    if scenario == "B":
        timing = heartbeat_timing(record)
        record.setdefault("heartbeat_timing", {}).update(timing)
        device = (record.get("devices") or {}).get("subject") or {}
        if device and "termination" not in record:
            before = recorded_pal_state(record, "before_change", device)["grant"]
            updated = recorded_pal_state(record, "after_change", device)["grant"]
            final = recorded_pal_state(record, "after_heartbeat", device)["grant"]
            if before and updated:
                last = final or updated
                record["termination"] = {
                    "phase": termination_phase(before, updated, final),
                    "kind": grant_termination_kind(last),
                    "reason": last.get("termination_reason"),
                }

    classification, reasons = classify_run(record)
    retained = (
        has_intervention_evidence(record)
        if failure else classification in COMPLETED
    )
    # A system failure observed during preparation remains retained, as before.
    if failure and (
        failure.get("classification") == "system_failure"
        or classification == "system_failure"
    ):
        retained = True

    if failure:
        harness_status = (
            "interrupted" if failure["classification"] == "interrupted" else "failed"
        )
    else:
        harness_status = "completed"

    if not missing and not failure:
        coverage = "complete"
    elif has_intervention_evidence(record):
        coverage = "partial"
    else:
        coverage = "not_observed"

    follow_up = {
        "A": ("A9_control", "A10_restore_peer", "A11", "A11_control"),
        "B": ("B12_control",),
        "C": ("C8", "C9_control", "C12", "C13_control"),
    }[scenario]
    record["execution"] = {
        "harness_status": harness_status,
        "failure": failure,
        "secondary_failures": list(record.get("secondary_failures") or []),
    }
    individual = [obs["classification"] for obs in observations.values()]
    if "system_failure" in individual:
        scientific = "system_failure"
    elif "unexpected_behavior" in individual:
        scientific = "unexpected_behavior"
    elif individual and all(c == "expected_behavior" for c in individual):
        scientific = "expected_behavior"
    elif "expected_behavior" in individual:
        scientific = "partially_confirmed"
    else:
        scientific = "inconclusive" if individual else "not_observed"
    record["scientific_result"] = {
        "classification": classification,
        "observed_decisions": scientific,
        "coverage": "complete" if not missing and not failure else (
            "partial" if has_intervention_evidence(record) else "not_observed"
        ),
    }
    record["coverage"] = {
        "status": coverage,
        "missing_steps": missing,
        "follow_up": {
            step: "observed" if step in requests else "incomplete"
            for step in follow_up
        },
    }
    if scenario == "A":
        restored = snapshot_state(record, "after_restore")
        record["coverage"]["restoration"] = (
            "complete" if restored and "A11" in requests else "incomplete"
        )
    record["resume"] = {
        "eligible": not retained,
        "reason": (
            "no post-intervention observation; explicit resume may retry"
            if not retained else "observed evidence is retained and will not be replaced"
        ),
    }
    record["artifact_integrity"] = {
        "status": "recorded",
        "cleanup_completed": bool(record.get("cleanup_completed")),
    }
    record["classification"] = classification
    record["classification_reasons"] = reasons

    existing = {row["step"]: row for row in record.get("rows") or []}
    for step, obs in observations.items():
        if step not in existing:
            request = requests.get(step, {})
            row = {
                "scenario": scenario, "repetition": record.get("repetition"),
                "run_id": record.get("run_id"), "step": step,
                "change_event": (record.get("change") or {}).get("name"),
                "state_before": snapshot_state(record, "before_change") or None,
                "state_after": snapshot_state(record, "after_change") or None,
                "same_connection_confirmed": obs.get("same_connection_confirmed"),
                "connection_classification": request.get("connection_classification"),
                "new_handshake_observed": request.get("new_handshake_observed"),
                "session_resumption": request.get("session_resumed"),
                "http_status": request.get("http_status"),
                "sas_response_code": request.get("sas_response_code"),
                "grant_state": None, "positive_control": None,
                "expected_result": obs.get("expected"),
                "observed_result": obs.get("observed"),
            }
            if scenario == "B" and record.get("devices"):
                device = record["devices"]["subject"]
                for name in ("after_heartbeat", "after_change", "before_change"):
                    state = snapshot_state(record, name)
                    if state:
                        row["grant_state"] = pal_state(state, device)["grant"]
                        break
            record.setdefault("rows", []).append(row)
            existing[step] = row

    for row in record.get("rows") or []:
        step = row["step"]
        window = STEP_WINDOWS.get(step)
        if window:
            row["same_connection_confirmed"] = windows[window]["confirmed"]
        row.update({
            "continuity_window": window,
            "continuity_status": windows[window]["status"] if window else None,
            "global_continuity": continuity_label(record["continuity_global"]),
            "connection_windows": {
                name: {"role": w["role"], "status": w["status"]}
                for name, w in windows.items()
            },
            "observation_classification": (
                observations[step]["classification"] if step in observations else None
            ),
            "harness_status": harness_status,
            "observation_coverage": coverage,
            "resume_eligible": not retained,
            "artifact_integrity": record["artifact_integrity"]["status"],
        })
        if scenario == "B":
            row["heartbeat_timing"] = heartbeat_timing(record)



def build_plan(args: argparse.Namespace) -> dict[str, Any]:
    if args.repetitions < 1:
        raise ValueError("--repetitions must be positive")
    if not 0 <= args.pal_wait_sec < 60:
        raise ValueError("--pal-wait-sec must be at least 0 and less than 60 seconds")
    scenarios = list(dict.fromkeys(args.scenarios))
    if not scenarios or any(s not in SCENARIOS for s in scenarios):
        raise ValueError("scenarios must be selected from A, B and C")
    return {
        "experiment": CAMPAIGN,
        "commit": git_snapshot(ROOT).get("commit"),
        "expected_image_id": args.image_id,
        "repetitions": args.repetitions,
        "scenarios": scenarios,
        "pal_wait_sec": args.pal_wait_sec,
        "timing": TIMING,
        "schedule": [
            {"key": f"{s}{r:03d}", "scenario": s, "repetition": r}
            for r in range(1, args.repetitions + 1) for s in scenarios
        ],
        "script_sha256": {p: sha256_file(ROOT / p) for p in (*SCRIPT_FILES, *CORE_FILES)},
        "retry_policy": (
            "explicit resume retries only preparation failures, harness failures and "
            "interruptions without intervention evidence; all completed and partial "
            "intervention observations are retained together with every previous attempt"
        ),
        "analysis_version": 2,
        "continuity_windows": {
            scenario: [
                {"name": name, "client": client, "from": first, "to": last, "role": role}
                for name, client, first, last, role in windows
            ]
            for scenario, windows in WINDOWS.items()
        },
        "heartbeat_mode": (
            "early experimental heartbeat for functional authorization testing; "
            "not a WInnForum timing conformance test"
        ),
    }


def load_attempts(out: Path) -> list[tuple[Path, dict[str, Any]]]:
    return [(p, read_json(p)) for p in sorted((out / "attempts").glob("*.json"))]


def retained_attempts(attempts: list[tuple[Path, dict[str, Any]]]) -> dict[str, dict]:
    retained: dict[str, dict] = {}
    for _, record in attempts:
        keep = (
            record.get("classification") in COMPLETED
            or (record.get("resume") or {}).get("eligible") is False
            or has_intervention_evidence(record)
            or (
                record.get("scenario") in CRITICAL_STEPS
                and any(
                    (r.get("http_status") or 0) >= 500
                    and r.get("step") in CRITICAL_STEPS[record["scenario"]]
                    for r in record.get("requests") or []
                )
            )
        )
        if keep:
            key = record["key"]
            if key in retained:
                raise ValueError(f"multiple completed observations for {key}")
            retained[key] = record
    return retained


def attempt_history(attempts: list[tuple[Path, dict[str, Any]]]) -> list[dict[str, Any]]:
    retained_ids = {r.get("run_id") for r in retained_attempts(attempts).values()}
    return [
        {
            "key": record.get("key"),
            "run_id": record.get("run_id"),
            "file": f"attempts/{path.name}",
            "sha256": sha256_file(path),
            "classification": record.get("classification"),
            "harness_status": (record.get("execution") or {}).get(
                "harness_status", record.get("status")
            ),
            "coverage": (record.get("coverage") or {}).get("status"),
            "retained": record.get("run_id") in retained_ids,
        }
        for path, record in attempts
    ]


def persist(out: Path, plan: dict[str, Any]) -> dict[str, dict]:
    attempts = load_attempts(out)
    retained = retained_attempts(attempts)
    rows: list[dict[str, Any]] = []
    for item in plan["schedule"]:
        record = retained.get(item["key"])
        if record is None:
            candidates = [r for _, r in attempts if r.get("key") == item["key"]]
            if not candidates:
                continue
            record = candidates[-1]
        if record.get("rows"):
            current = [{**r, "classification": record["classification"]} for r in record["rows"]]
        else:
            current = [{
                "scenario": record["scenario"], "repetition": record["repetition"],
                "run_id": record["run_id"], "step": "incomplete",
                "classification": record.get("classification"),
                "observed_result": record.get("failure"),
            }]
        history = [
            r["run_id"] for _, r in attempts if r.get("key") == item["key"]
        ]
        windows = record.get("connection_windows") or {}
        for row in current:
            row["attempt_history"] = history
            row["attempt_count"] = len(history)
            if record.get("scenario") in WINDOWS:
                for name, _, _, _, _ in WINDOWS[record["scenario"]]:
                    row[f"continuity_{name}"] = (
                        windows[name]["status"] if name in windows else None
                    )
        rows.extend(current)
    write_csv(out / "summary.csv", rows, FIELDS)
    return retained


def verify_complete(out: Path, plan: dict[str, Any]) -> None:
    frozen = read_json(out / "plan.json")
    body = {k: v for k, v in frozen.items() if k not in ("created_utc", "plan_sha256")}
    if frozen.get("plan_sha256") != digest(body) or body != plan:
        raise ValueError("frozen plan mismatch")
    attempts = load_attempts(out)
    retained = retained_attempts(attempts)
    expected = {item["key"] for item in plan["schedule"]}
    if set(retained) != expected:
        raise ValueError("persistent mTLS revocation collection is incomplete")
    for _, record in attempts:
        if record.get("cleanup_errors"):
            # A later resume may have cleaned resources left by an interrupted run.
            if not record.get("cleanup_recovered"):
                raise ValueError(f"unresolved cleanup failure in {record['run_id']}")
        if record.get("status") == "running":
            raise ValueError(f"unfinished attempt {record['run_id']}")
    for record in retained.values():
        if record.get("plan_sha256") != frozen["plan_sha256"]:
            raise ValueError("attempt belongs to another plan")
    manifest = read_json(out / "manifest.json")
    if manifest.get("status") != "completed":
        raise ValueError("campaign manifest is not completed")
    if "attempt_history" in manifest or frozen.get("analysis_version") == 2:
        if manifest.get("attempt_history") != attempt_history(attempts):
            raise ValueError("attempt artifacts differ from the recorded manifest")
        if manifest.get("summary_sha256") != sha256_file(out / "summary.csv"):
            raise ValueError("summary.csv differs from the recorded manifest")
    for path in out.rglob("*"):
        if path.is_file() and path.suffix in (".json", ".csv"):
            content = path.read_text(encoding="utf-8")
            if re.search(r"-----BEGIN [A-Z ]*PRIVATE KEY-----", content):
                raise ValueError(f"private key material found in {path}")


def cleanup_previous(out: Path) -> None:
    for path, record in load_attempts(out):
        pending = (
            record.get("status") == "running" or record.get("cleanup_errors")
            or not record.get("cleanup_completed")
        )
        if not pending:
            continue
        errors = remove_owned(record["run_id"])
        if not errors:
            for directory in record.get("temporary_directories", []):
                try:
                    remove_temp(directory, record["run_id"])
                except Exception as exc:  # noqa: BLE001
                    errors.append(str(exc))
        if errors:
            raise ValueError(f"cannot clean previous attempt {record['run_id']}: {errors}")
        was_running = record.get("status") == "running"
        if was_running:
            interruption = {
                "classification": "interrupted",
                "message": "previous process ended before finalizing the attempt",
            }
            if record.get("failure"):
                record.setdefault("secondary_failures", []).append(interruption)
            else:
                record["failure"] = interruption
            record.update({"status": "finished", "finished": stamp()})
        if record.get("cleanup_errors"):
            record["cleanup_recovered"] = True
        record["cleanup_completed"] = True
        if was_running:
            finalize_evidence(record)
        elif "artifact_integrity" in record:
            record["artifact_integrity"]["cleanup_completed"] = True
        save_json(path, record)


def run_repetition(lab: Lab) -> bool:
    """Execute one repetition and preserve its evidence. Return whether interrupted."""
    record = lab.record
    interrupted = False
    started = time.monotonic()
    try:
        lab.prepare_pki()
        lab.start()
        lab.admin_client = Client(lab, "admin", "domain_proxy")
        {"A": scenario_a, "B": scenario_b, "C": scenario_c}[record["scenario"]](lab)
    except KeyboardInterrupt:
        interrupted = True
        record["failure"] = {"classification": "interrupted", "message": "external interruption"}
    except Stop as exc:
        record["failure"] = {"classification": exc.classification, "message": redact(str(exc))}
    except Exception as exc:  # noqa: BLE001
        if not record.get("measurement_started"):
            classification = (
                "harness_failure" if isinstance(exc, (KeyError, TypeError, AttributeError, NameError))
                else "preparation_failure"
            )
        elif isinstance(exc, (KeyError, TypeError, AttributeError, NameError, ValueError)):
            classification = "harness_failure"
        else:
            classification = "harness_failure"
            try:
                if lab.container_id and not lab.state()["running"]:
                    classification = "system_failure"
            except Exception:  # noqa: BLE001
                pass
        record["failure"] = {
            "classification": classification,
            "message": redact(f"{type(exc).__name__}: {exc}"),
        }
    finally:
        try:
            errors = lab.cleanup()
        except KeyboardInterrupt:
            interrupted = True
            errors = ["cleanup interrupted"]
            record.setdefault("secondary_failures", []).append({
                "classification": "interrupted", "message": "cleanup interrupted",
            })
        except Exception as exc:  # noqa: BLE001
            errors = [redact(f"{type(exc).__name__}: {exc}")]
        record["cleanup_errors"] = [redact(e) for e in errors]
        record["cleanup_completed"] = not errors
        try:
            finalize_evidence(record)
        except Exception as exc:  # noqa: BLE001
            # Keep the raw evidence and prevent automatic replacement of observations.
            record["analysis_error"] = redact(f"{type(exc).__name__}: {exc}")
            keep = has_intervention_evidence(record) or (
                (record.get("failure") or {}).get("classification") == "system_failure"
            )
            record["classification"] = (
                "inconclusive" if keep or not record.get("failure")
                else record["failure"]["classification"]
            )
            record["classification_reasons"] = [record["analysis_error"]]
            record["resume"] = {
                "eligible": not (keep or not record.get("failure")),
                "reason": "evidence analysis failed; raw evidence preserved",
            }
            record["artifact_integrity"] = {
                "status": "analysis_failed",
                "cleanup_completed": not errors,
            }
        record.update({
            "status": "finished", "finished": stamp(),
            "duration_sec": time.monotonic() - started,
        })
        lab.save()
    return interrupted


def execute(args: argparse.Namespace, out: Path, plan: dict[str, Any]) -> int:
    previous = load_attempts(out)
    if previous and not args.resume:
        raise ValueError("campaign already contains executions; use --resume")
    image_id = inspect_image(args.image)
    if args.image_id and args.image_id != image_id:
        raise ValueError("Docker image differs from the frozen image")
    commit = git_snapshot(ROOT).get("commit")
    manifest_path = out / "manifest.json"
    if manifest_path.exists():
        manifest = read_json(manifest_path)
        if (
            manifest.get("image", {}).get("id") != image_id
            or manifest.get("git", {}).get("commit") != commit
            or manifest.get("plan_sha256") != plan["plan_sha256"]
        ):
            raise ValueError("cannot resume with a different image, commit or plan")
    else:
        manifest = capture_manifest(
            seed=0, n=len(plan["schedule"]), warmup=0,
            script_paths=[ROOT / p for p in SCRIPT_FILES],
            extra={
                "experiment": CAMPAIGN, "plan_sha256": plan["plan_sha256"],
                "image": {"tag": args.image, "id": image_id, "digest": image_digest(args.image)},
                "pki": "independent disposable laboratory PKI per repetition",
                "invocations": [],
            },
        )
    invocation = {"started": stamp(), "status": "running"}
    manifest["invocations"].append(invocation)
    manifest["status"] = "running"
    save_json(manifest_path, manifest)

    def finish(status: str, code: int) -> int:
        retained = persist(out, plan)
        attempts = load_attempts(out)
        invocation.update({"finished": stamp(), "status": status})
        manifest.update({
            "status": status, "retained_runs": len(retained),
            "attempt_count": len(attempts),
            "attempt_history": attempt_history(attempts),
            "summary_sha256": sha256_file(out / "summary.csv"),
            "partial_runs": sum(
                (r.get("coverage") or {}).get("status") == "partial"
                for r in retained.values()
            ),
        })
        save_json(manifest_path, manifest)
        return code

    try:
        cleanup_previous(out)
        thermal = wait_thermal_gate(
            max_tctl_c=65.0, max_load1=1.0, max_cpu_pct=10.0, timeout_sec=900.0,
            out_path=out / "thermal" / f"gate_{len(manifest['invocations']):03d}.json",
            label=CAMPAIGN,
        )
        if not thermal.get("passed"):
            invocation["error"] = "thermal gate timeout"
            return finish("preparation_failed", 2)
        retained = retained_attempts(load_attempts(out))
        for item in plan["schedule"]:
            if item["key"] in retained:
                continue
            run_id = new_run_id()
            attempts = load_attempts(out)
            sequence = len(attempts) + 1
            path = out / "attempts" / f"{sequence:04d}_{item['key']}_{run_id}.json"
            record = {
                **item, "run_id": run_id, "status": "running",
                "previous_attempts": [
                    r["run_id"] for _, r in attempts if r.get("key") == item["key"]
                ],
                "classification": "interrupted", "started": stamp(),
                "commit": commit, "image_id": image_id,
                "plan_sha256": plan["plan_sha256"],
                "pal_wait_sec": plan["pal_wait_sec"],
                "requests": [], "events": [], "snapshots": {}, "rows": [],
                "generations": [], "temporary_directories": [],
            }
            save_json(path, record)
            interrupted = run_repetition(Lab(record, path, image_id))
            persist(out, plan)
            print(f"{item['key']} {record['classification']}", flush=True)
            if interrupted:
                return finish("interrupted", 130)
            if (
                record["cleanup_errors"] or record["classification"] in RETRYABLE
                or (record.get("failure") or {}).get("classification") in RETRYABLE
                or record.get("analysis_error")
            ):
                return finish("incomplete", 2)
    except KeyboardInterrupt:
        return finish("interrupted", 130)
    except Exception as exc:  # noqa: BLE001
        invocation["error"] = redact(f"{type(exc).__name__}: {exc}")
        return finish("incomplete", 2)
    code = finish("completed", 0)
    verify_complete(out, {k: v for k, v in plan.items() if k not in ("created_utc", "plan_sha256")})
    return code


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--out-dir", type=Path, required=True)
    p.add_argument("--image", default="sas-agent:evaluation")
    p.add_argument("--image-id")
    p.add_argument("--repetitions", type=int, default=10)
    p.add_argument("--scenarios", nargs="+", choices=SCENARIOS, default=list(SCENARIOS))
    p.add_argument(
        "--pal-wait-sec", type=float, default=10.0,
        help="wait after initial PAL heartbeat, preserving the connection with Spectrum Inquiry",
    )
    mode = p.add_mutually_exclusive_group()
    mode.add_argument("--prepare-only", action="store_true")
    mode.add_argument("--plan-only", action="store_true")
    mode.add_argument("--verify-complete", action="store_true")
    p.add_argument("--resume", action="store_true")
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    out = args.out_dir.expanduser().resolve()
    evidence = (ROOT / "evidence").resolve()
    runs = evidence / "runs"
    if (out == evidence or evidence in out.parents) and runs not in out.parents:
        print("refusing to write into historical evidence", file=sys.stderr)
        return 2
    previous_handler = None
    try:
        plan = build_plan(args)
        if args.plan_only:
            print(json.dumps(plan, indent=2, ensure_ascii=False))
            return 0
        if args.verify_complete:
            verify_complete(out, plan)
            return 0
        out.mkdir(parents=True, exist_ok=True)
        with (out / ".lock").open("a", encoding="utf-8") as lock:
            try:
                fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as exc:
                raise ValueError(f"another process is using {out}") from exc
            frozen = freeze(out, plan)
            if args.prepare_only:
                print(f"Prepared {len(frozen['schedule'])} repetitions: {out / 'plan.json'}")
                return 0

            def terminate(signum: int, frame: Any) -> None:
                raise KeyboardInterrupt

            previous_handler = signal.signal(signal.SIGTERM, terminate)
            return execute(args, out, frozen)
    except (ValueError, OSError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2
    finally:
        if previous_handler is not None:
            signal.signal(signal.SIGTERM, previous_handler)


if __name__ == "__main__":
    raise SystemExit(main())
