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
from cryptography.hazmat.primitives import hashes
from cryptography.x509.oid import ExtendedKeyUsageOID

LOAD_DIR = Path(__file__).resolve().parent
ROOT = LOAD_DIR.parents[1]
for _p in (LOAD_DIR, ROOT):
    if str(_p) not in sys.path:
        sys.path.insert(0, str(_p))

from cert_matrix_bench import _client_ctx  # noqa: E402
from common import (  # noqa: E402
    DockerRunSpec, build_mtls_context, capture_manifest, cert_sha256_fingerprint,
    docker_run, git_snapshot, image_digest, new_run_id, sha256_file, wait_http_200,
    wait_thermal_gate,
)
from provisioning_validation import (  # noqa: E402
    digest, freeze, inspect_image, read_json, save_json, write_csv,
)
from tls_mtls_overhead_bench import _observed_fields, _Trace  # noqa: E402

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
    "classification",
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
    if not local or not remote or inode is None:
        return None
    return (
        tuple(local), tuple(remote), inode,
        obs.get("server_instance"), obs.get("server_generation"),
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


def continuity(requests: list[dict[str, Any]]) -> bool | None:
    """Confirm continuity only across every request, including keep-alive probes."""
    if len(requests) < 2:
        return None
    base = requests[0]
    key = endpoint_key(base)
    unknown = (
        key is None
        or base.get("tcp_connections_started") != 1
        or base.get("tls_handshakes_completed") != 1
    )
    for previous, current in zip(requests, requests[1:]):
        if current.get("tcp_connections_started", 0) or current.get("tls_handshakes_started", 0):
            return False
        if (
            current.get("server_instance") != base.get("server_instance")
            or current.get("server_generation") != base.get("server_generation")
        ):
            return False
        current_key = endpoint_key(current)
        if key is not None and current_key is not None and current_key != key:
            return False
        if (
            current_key is None
            or current.get("connection_classification") != "reused_connection"
            or previous.get("server_closed_connection")
        ):
            unknown = True
    return None if unknown else True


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
            (self.certs / f"{name}.key").write_bytes(fixture._pem(cert))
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
            baseline="A4", control=c1)
    add_row(lab, "A11", "HTTP 200", before=sorted(peers(after)),
            after=sorted(peers(restored)), baseline="A4", control=c2)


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
            grant=sf["grant"], control=c1, baseline="B3_register_subject")


def resumption_probe(lab: Lab, subject: Client, step: str) -> dict[str, Any]:
    """Supplementary new TCP connection offering the original TLS session."""
    obs: dict[str, Any] = {
        "request_id": f"{lab.run_id}-r{len(lab.record['requests']) + 1:04d}",
        "step": step, "client": f"{lab.run_id}/{step}", "method": "GET",
        "path": "/v1.3/status", "supplementary": True,
        "server_instance": lab.container_id, "server_generation": lab.generation,
        "started": stamp(), "http_status": None, "sas_response_code": None,
        "tcp_connections_started": 0, "tls_handshakes_started": 0,
        "tls_handshakes_completed": 0, "session_resumed": None,
        "connection_classification": "insufficient_evidence",
    }
    errors: list[dict[str, Any]] = []
    try:
        sock = info(subject.stream, "socket")
        session = sock.session if isinstance(sock, ssl.SSLSocket) else subject.tls_session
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
    add_row(lab, "C9_resumption", "supplementary session resumption observation",
            control=c9_control)
    add_row(lab, "C12", "TLS certificate revoked", before=initial_crl,
            after=updated, control=c13)
    add_row(lab, "C12_resumption", "supplementary session resumption observation",
            control=c13)
    add_row(lab, "C13_control", "HTTP 200", control=c13)


def classify_run(record: dict[str, Any]) -> tuple[str, list[str]]:
    failure = record.get("failure")
    if failure:
        return failure["classification"], [failure["message"]]
    scenario = record["scenario"]
    critical = {
        "A": ("A4", "A5", "A8", "A11", "A5_control", "A9_control", "A11_control"),
        "B": ("B6", "B10", "B6_control", "B12_control"),
        "C": ("C3", "C4_control", "C7", "C8", "C9_control", "C12", "C13_control"),
    }[scenario]
    requests = {r["step"]: r for r in record.get("requests", [])}
    missing = [s for s in critical if s not in requests]
    server_errors = [
        s for s in critical if s in requests and (requests[s].get("http_status") or 0) >= 500
    ]
    if server_errors:
        return "system_failure", [f"HTTP server error at {s}" for s in server_errors]
    if missing:
        return "inconclusive", [f"missing observation: {s}" for s in missing]

    reasons = list(record.get("confounders") or [])
    if record.get("continuity") is not True:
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
        return "inconclusive", reasons
    checks = record.get("checks") or {}
    if not checks:
        return "inconclusive", ["no classification checks recorded"]
    different = [name for name, passed in checks.items() if not passed]
    if different:
        return "unexpected_behavior", different
    return "expected_behavior", []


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
            "interruptions; all completed observations are retained"
        ),
    }


def load_attempts(out: Path) -> list[tuple[Path, dict[str, Any]]]:
    return [(p, read_json(p)) for p in sorted((out / "attempts").glob("*.json"))]


def retained_attempts(attempts: list[tuple[Path, dict[str, Any]]]) -> dict[str, dict]:
    retained: dict[str, dict] = {}
    for _, record in attempts:
        if record.get("classification") in COMPLETED:
            key = record["key"]
            if key in retained:
                raise ValueError(f"multiple completed observations for {key}")
            retained[key] = record
    return retained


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
            rows.extend({**r, "classification": record["classification"]} for r in record["rows"])
        else:
            rows.append({
                "scenario": record["scenario"], "repetition": record["repetition"],
                "run_id": record["run_id"], "step": "incomplete",
                "classification": record.get("classification"),
                "observed_result": record.get("failure"),
            })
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
        if record.get("status") == "running":
            record.update({
                "status": "finished", "classification": "interrupted",
                "failure": {"classification": "interrupted",
                            "message": "previous process ended before finalizing the attempt"},
                "finished": stamp(),
            })
        if record.get("cleanup_errors"):
            record["cleanup_recovered"] = True
        record["cleanup_completed"] = True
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
        except Exception as exc:  # noqa: BLE001
            errors = [f"{type(exc).__name__}: {exc}"]
        record["cleanup_errors"] = errors
        record["cleanup_completed"] = not errors
        classification, reasons = classify_run(record)
        record.update({
            "status": "finished", "classification": classification,
            "classification_reasons": reasons, "finished": stamp(),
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
        invocation.update({"finished": stamp(), "status": status})
        manifest.update({
            "status": status, "retained_runs": len(retained),
            "attempt_count": len(load_attempts(out)),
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
            sequence = len(load_attempts(out)) + 1
            path = out / "attempts" / f"{sequence:04d}_{item['key']}_{run_id}.json"
            record = {
                **item, "run_id": run_id, "status": "running",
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
            if record["cleanup_errors"] or record["classification"] in RETRYABLE:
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
    p.add_argument("--image", default="sas-agent:article")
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
