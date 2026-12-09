#!/usr/bin/env python3
"""Multi-Replica 3-Plane Chaos & BYO Python Worker End-to-End Verification Suite.

Launches:
  - Built-in HTTP round-robin reverse proxy (ThreadingHTTPServer)
  - 2x stream-control-plane replicas (sharing DB + storage)
  - 2x stream-playback replicas (sharing DB + storage, isolated /streams/* routes)
  - 1x stream-worker (DB-less HTTP mode, killed mid-job with SIGKILL)
  - 1x examples/custom-python-worker/worker.py --once (DB-less, secret-less)

Supports both full Postgres + S3/MinIO mode (--database-url / --s3-*) for CI
and zero-dependency local multi-process mode (SQLite WAL + shared local storage).
Standard-library only. Never uses shell=True.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass, field
import hashlib
import hmac
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
from typing import Any
import urllib.parse
import uuid

REPO_ROOT = Path(__file__).resolve().parent.parent
CUSTOM_WORKER_PATH = REPO_ROOT / "examples" / "custom-python-worker" / "worker.py"
WEB_DIR = REPO_ROOT / "web"

BOOTSTRAP_ADMIN_KEY = f"e2e-adm-{secrets.token_hex(16)}"
MASTER_KEY = secrets.token_hex(32)
WORKER_CONTROL_TOKEN = f"e2e-wrk-{secrets.token_hex(20)}"
PLAYBACK_SIGNING_SECRET = f"e2e-pbk-{secrets.token_hex(20)}"

HOP_BY_HOP_HEADERS = frozenset({
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailers",
    "transfer-encoding",
    "upgrade",
})


def log(msg: str) -> None:
    ts = time.strftime("%H:%M:%S")
    print(f"[{ts}] {msg}", flush=True)


def is_playback_path(path_only: str) -> bool:
    if path_only.startswith("/streams/") or path_only == "/streams":
        return True
    if path_only.startswith("/watch/"):
        return True
    if re.match(r"^/v1/videos/[^/]+/abr-config$", path_only):
        return True
    return False


def pick_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        return int(sock.getsockname()[1])


def http_call(
    url: str,
    method: str = "GET",
    json_body: Any = None,
    raw_body: bytes | None = None,
    headers: dict[str, str] | list[tuple[str, str]] | None = None,
    timeout: float = 20.0,
) -> tuple[int, list[tuple[str, str]], bytes]:
    parsed = urllib.parse.urlsplit(url)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise ValueError(f"invalid HTTP URL: {url!r}")
    target = parsed.path or "/"
    if parsed.query:
        target = f"{target}?{parsed.query}"

    req_headers: list[tuple[str, str]] = []
    if isinstance(headers, dict):
        req_headers.extend((str(k), str(v)) for k, v in headers.items())
    elif isinstance(headers, list):
        req_headers.extend((str(k), str(v)) for k, v in headers)

    lower_keys = {k.lower() for k, _ in req_headers}
    body_bytes = raw_body
    if json_body is not None:
        body_bytes = json.dumps(json_body).encode("utf-8")
        if "content-type" not in lower_keys:
            req_headers.append(("Content-Type", "application/json"))
    if body_bytes is not None and "content-length" not in lower_keys:
        req_headers.append(("Content-Length", str(len(body_bytes))))

    conn: http.client.HTTPConnection
    if parsed.scheme == "https":
        conn = http.client.HTTPSConnection(parsed.netloc, timeout=timeout)
    else:
        conn = http.client.HTTPConnection(parsed.netloc, timeout=timeout)

    has_host = "host" in lower_keys
    try:
        conn.putrequest(method.upper(), target, skip_host=has_host)
        for k, v in req_headers:
            conn.putheader(k, v)
        conn.endheaders()
        if body_bytes:
            conn.send(body_bytes)
        resp = conn.getresponse()
        resp_headers = list(resp.getheaders())
        resp_body = resp.read()
        return resp.status, resp_headers, resp_body
    finally:
        conn.close()


def http_json(
    url: str,
    method: str = "GET",
    json_body: Any = None,
    raw_body: bytes | None = None,
    headers: dict[str, str] | None = None,
    expected_status: int | tuple[int, ...] = 200,
    timeout: float = 20.0,
) -> tuple[int, list[tuple[str, str]], Any]:
    status, resp_headers, raw = http_call(
        url, method=method, json_body=json_body, raw_body=raw_body, headers=headers, timeout=timeout
    )
    expected = (expected_status,) if isinstance(expected_status, int) else expected_status
    if status not in expected:
        preview = raw.decode("utf-8", errors="replace")[:500]
        raise AssertionError(f"{method} {url} returned HTTP {status} (expected {expected}): {preview}")
    parsed = json.loads(raw.decode("utf-8")) if raw else None
    return status, resp_headers, parsed


def extract_cookie_value(resp_headers: list[tuple[str, str]], cookie_name: str) -> tuple[str, str]:
    for name, value in resp_headers:
        if name.lower() == "set-cookie":
            first_part = value.split(";", 1)[0].strip()
            if "=" in first_part:
                k, v = first_part.split("=", 1)
                if k.strip() == cookie_name:
                    return v.strip(), value
    raise AssertionError(f"missing Set-Cookie for {cookie_name!r} in headers: {resp_headers!r}")


@dataclass
class ProxyState:
    cp_targets: list[tuple[str, int]]
    pb_targets: list[tuple[str, int]]
    lock: threading.Lock = field(default_factory=threading.Lock)
    cp_idx: int = 0
    pb_idx: int = 0
    cp_hits: list[int] = field(default_factory=lambda: [0, 0])
    pb_hits: list[int] = field(default_factory=lambda: [0, 0])

    def next_upstream(self, path_only: str) -> tuple[str, int]:
        with self.lock:
            if is_playback_path(path_only):
                idx = self.pb_idx % len(self.pb_targets)
                self.pb_idx += 1
                self.pb_hits[idx] += 1
                return self.pb_targets[idx]
            idx = self.cp_idx % len(self.cp_targets)
            self.cp_idx += 1
            self.cp_hits[idx] += 1
            return self.cp_targets[idx]


def make_proxy_handler(state: ProxyState) -> type[BaseHTTPRequestHandler]:
    class ReverseProxyHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, format: str, *args: Any) -> None:
            return

        def _read_request_body(self) -> bytes:
            te = (self.headers.get("Transfer-Encoding") or "").lower()
            if "chunked" in te:
                chunks: list[bytes] = []
                while True:
                    line = self.rfile.readline().split(b";", 1)[0].strip()
                    size = int(line or b"0", 16)
                    if size == 0:
                        while True:
                            trailer = self.rfile.readline()
                            if trailer in (b"", b"\r\n", b"\n"):
                                break
                        break
                    chunks.append(self.rfile.read(size))
                    self.rfile.read(2)  # CRLF
                return b"".join(chunks)
            length = int(self.headers.get("Content-Length") or "0")
            return self.rfile.read(length) if length > 0 else b""

        def _forward(self) -> None:
            self.close_connection = True
            parsed = urllib.parse.urlsplit(self.path)
            host, port = state.next_upstream(parsed.path)
            body = self._read_request_body()
            fwd_headers: list[tuple[str, str]] = []
            for k, v in self.headers.items():
                if k.lower() in HOP_BY_HOP_HEADERS:
                    continue
                fwd_headers.append((k, v))
            if body or "content-length" in {k.lower() for k, _ in fwd_headers}:
                fwd_headers = [(k, v) for k, v in fwd_headers if k.lower() != "content-length"]
                fwd_headers.append(("Content-Length", str(len(body))))
            fwd_headers.append(("X-Forwarded-For", self.client_address[0]))
            fwd_headers.append(("X-Forwarded-Proto", "http"))
            fwd_headers.append(("Connection", "close"))

            conn = http.client.HTTPConnection(host, port, timeout=60.0)
            try:
                conn.putrequest(self.command, self.path, skip_host=any(k.lower() == "host" for k, _ in fwd_headers))
                for k, v in fwd_headers:
                    conn.putheader(k, v)
                conn.endheaders()
                if body:
                    conn.send(body)
                resp = conn.getresponse()
                resp_body = resp.read()
                self.send_response(resp.status, resp.reason)
                for k, v in resp.getheaders():
                    if k.lower() in HOP_BY_HOP_HEADERS or k.lower() == "content-length":
                        continue
                    self.send_header(k, v)
                self.send_header("Content-Length", str(len(resp_body)))
                self.send_header("Connection", "close")
                self.end_headers()
                if self.command.upper() != "HEAD" and resp_body:
                    self.wfile.write(resp_body)
            except (BrokenPipeError, ConnectionResetError):
                pass
            except Exception as exc:
                err_bytes = f"proxy upstream error: {exc}".encode("utf-8")
                self.send_response(502)
                self.send_header("Content-Type", "text/plain")
                self.send_header("Content-Length", str(len(err_bytes)))
                self.end_headers()
                self.wfile.write(err_bytes)
            finally:
                conn.close()

        def do_GET(self) -> None: self._forward()
        def do_POST(self) -> None: self._forward()
        def do_PUT(self) -> None: self._forward()
        def do_DELETE(self) -> None: self._forward()
        def do_PATCH(self) -> None: self._forward()
        def do_HEAD(self) -> None: self._forward()
        def do_OPTIONS(self) -> None: self._forward()

    return ReverseProxyHandler


def ensure_s3_bucket(endpoint: str, bucket: str, region: str, access_key: str, secret_key: str) -> None:
    """Best-effort AWS SigV4 PUT /{bucket} for MinIO/S3 test setups."""
    parsed = urllib.parse.urlsplit(endpoint.rstrip("/"))
    host = parsed.netloc
    now = time.gmtime()
    amz_date = time.strftime("%Y%m%dT%H%M%SZ", now)
    date_stamp = time.strftime("%Y%m%d", now)
    payload_hash = hashlib.sha256(b"").hexdigest()
    canonical_uri = f"/{urllib.parse.quote(bucket.strip('/'), safe='')}"
    canonical_headers = f"host:{host}\nx-amz-content-sha256:{payload_hash}\nx-amz-date:{amz_date}\n"
    signed_headers = "host;x-amz-content-sha256;x-amz-date"
    canonical_req = f"PUT\n{canonical_uri}\n\n{canonical_headers}\n{signed_headers}\n{payload_hash}"
    scope = f"{date_stamp}/{region}/s3/aws4_request"
    str_to_sign = f"AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{hashlib.sha256(canonical_req.encode()).hexdigest()}"

    def _sign(key: bytes, msg: str) -> bytes:
        return hmac.new(key, msg.encode("utf-8"), hashlib.sha256).digest()

    k_date = _sign(("AWS4" + secret_key).encode("utf-8"), date_stamp)
    k_region = _sign(k_date, region)
    k_service = _sign(k_region, "s3")
    k_signing = _sign(k_service, "aws4_request")
    signature = hmac.new(k_signing, str_to_sign.encode("utf-8"), hashlib.sha256).hexdigest()
    auth_hdr = f"AWS4-HMAC-SHA256 Credential={access_key}/{scope}, SignedHeaders={signed_headers}, Signature={signature}"

    url = f"{parsed.scheme}://{parsed.netloc}{canonical_uri}"
    status, _, body = http_call(
        url,
        method="PUT",
        raw_body=b"",
        headers={
            "Host": host,
            "x-amz-date": amz_date,
            "x-amz-content-sha256": payload_hash,
            "Authorization": auth_hdr,
        },
        timeout=15.0,
    )
    if status not in (200, 204, 409):
        raise RuntimeError(f"failed ensuring S3 bucket {bucket!r} at {endpoint}: HTTP {status} {body.decode('utf-8', 'replace')}")


def render_toml_config(
    port: int,
    database_url: str,
    staging_dir: Path,
    local_root: Path | None,
    s3_cfg: dict[str, str] | None,
) -> str:
    lines = [
        "[server]",
        'host = "127.0.0.1"',
        f"port = {port}",
        'cors_allowed_origins = ["*"]',
        "",
        "[database]",
        f'url = "{database_url}"',
        "max_connections = 8",
        "acquire_timeout_secs = 10",
        "",
        "[storage]",
    ]
    if s3_cfg:
        lines.extend([
            'backend = "s3"',
            f's3_bucket = "{s3_cfg["bucket"]}"',
            f's3_region = "{s3_cfg["region"]}"',
            f's3_endpoint = "{s3_cfg["endpoint"]}"',
            "allow_private_endpoints = true",
            "delete_raw_after_ready = true",
        ])
    else:
        assert local_root is not None
        lines.extend([
            'backend = "local"',
            f'local_root = "{local_root.as_posix()}"',
            "delete_raw_after_ready = true",
        ])

    lines.extend([
        "",
        "[transcoder]",
        'accel = "cpu"',
        'packager = "auto"',
        'profiles = ["360p", "480p", "720p"]',
        'encode_preset = "veryslow"',
        "ffmpeg_threads = 1",
        "remux_if_compatible = false",
        'encryption_mode = "none"',
        "segment_duration_secs = 2",
        "keyframe_interval_secs = 2",
        f'raw_staging_dir = "{staging_dir.as_posix()}"',
        "min_free_staging_bytes = 0",
        "",
        "[webhooks]",
        "allow_private_urls = true",
        "",
        "[auth]",
        'mode = "api_key"',
        "allow_public_streams = true",
        f'playback_signing_secret = "{PLAYBACK_SIGNING_SECRET}"',
        "playback_token_ttl_secs = 3600",
        "",
        "[[auth.api_keys]]",
        f'key = "{BOOTSTRAP_ADMIN_KEY}"',
        'roles = ["admin", "operator", "uploader", "viewer"]',
        "",
        "[security]",
        "protect_admin_routes = true",
        "allow_plaintext_dev_secrets = false",
        "hardened = false",
        "public_expose_admin = true",
        "",
    ])
    return "\n".join(lines)


def wait_ready(url: str, name: str, proc: subprocess.Popen[str], timeout: float = 30.0) -> None:
    deadline = time.monotonic() + timeout
    last_err = ""
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(f"{name} exited early with code {proc.returncode}")
        try:
            status, _, body = http_call(f"{url}/healthz/ready", timeout=2.0)
            if status == 200:
                return
            last_err = f"HTTP {status}: {body.decode('utf-8', 'replace')}"
        except Exception as exc:
            last_err = str(exc)
        time.sleep(0.25)
    raise TimeoutError(f"{name} did not become ready within {timeout}s ({last_err})")


def upload_video_via_api(proxy_url: str, src_path: Path, api_key: str, title: str) -> str:
    file_size = src_path.stat().st_size
    _, _, created = http_json(
        f"{proxy_url}/v1/videos",
        method="POST",
        json_body={
            "title": title,
            "filename": src_path.name,
            "size_bytes": file_size,
            "content_type": "video/mp4",
        },
        headers={"X-API-Key": api_key},
        expected_status=(200, 201),
    )
    video_id = str(created["video_id"])
    upload_method = str(created.get("upload_method", "tus"))
    upload_url = urllib.parse.urljoin(proxy_url + "/", str(created["upload_url"]))
    raw_bytes = src_path.read_bytes()

    if upload_method == "presigned":
        presigned = created.get("presigned_put") or {}
        raw_hdrs = presigned.get("headers") or {}
        hdrs = dict(raw_hdrs) if isinstance(raw_hdrs, dict) else {str(k): str(v) for k, v in raw_hdrs}
        status, _, body = http_call(upload_url, method="PUT", raw_body=raw_bytes, headers=hdrs, timeout=60.0)
        if not (200 <= status < 300):
            raise AssertionError(f"presigned upload PUT failed: {status} {body.decode('utf-8', 'replace')}")
        complete_url = urllib.parse.urljoin(proxy_url + "/", str(created["complete_url"]))
        http_json(complete_url, method="POST", json_body={}, headers={"X-API-Key": api_key}, expected_status=(200, 202))
    else:
        status, _, body = http_call(
            upload_url,
            method="PUT",
            raw_body=raw_bytes,
            headers={"X-API-Key": api_key, "Content-Type": "video/mp4"},
            timeout=60.0,
        )
        if not (200 <= status < 300):
            raise AssertionError(f"direct upload PUT failed: {status} {body.decode('utf-8', 'replace')}")
    return video_id


def generate_test_video(dest: Path, duration_secs: int = 8) -> None:
    subprocess.run(
        [
            "ffmpeg", "-y", "-hide_banner", "-loglevel", "error",
            "-f", "lavfi", "-i", f"testsrc2=size=1280x720:rate=30:duration={duration_secs}",
            "-f", "lavfi", "-i", f"sine=frequency=440:sample_rate=48000:duration={duration_secs}",
            "-c:v", "libx264", "-preset", "ultrafast", "-pix_fmt", "yuv420p",
            "-c:a", "aac", "-b:a", "128k", str(dest),
        ],
        shell=False,
        check=True,
        timeout=60.0,
    )


def run_chaos_suite(args: argparse.Namespace) -> None:
    bin_dir = Path(args.bin_dir).resolve()
    cp_bin = bin_dir / "stream-control-plane"
    pb_bin = bin_dir / "stream-playback"
    wk_bin = bin_dir / "stream-worker"
    for b in (cp_bin, pb_bin, wk_bin):
        if not b.is_file():
            raise FileNotFoundError(f"missing binary {b}; run `cargo build --bins` first")
    if not CUSTOM_WORKER_PATH.is_file():
        raise FileNotFoundError(f"missing custom python worker: {CUSTOM_WORKER_PATH}")
    for tool in ("ffmpeg", "ffprobe"):
        if not shutil.which(tool):
            raise RuntimeError(f"missing required media tool on PATH: {tool}")

    s3_cfg: dict[str, str] | None = None
    if args.s3_endpoint or args.s3_bucket:
        if not (args.s3_endpoint and args.s3_bucket and args.s3_access_key and args.s3_secret_key):
            raise ValueError("S3 mode requires --s3-endpoint, --s3-bucket, --s3-access-key, and --s3-secret-key")
        s3_cfg = {
            "endpoint": args.s3_endpoint.rstrip("/"),
            "bucket": args.s3_bucket,
            "region": args.s3_region,
            "access_key": args.s3_access_key,
            "secret_key": args.s3_secret_key,
        }
        ensure_s3_bucket(s3_cfg["endpoint"], s3_cfg["bucket"], s3_cfg["region"], s3_cfg["access_key"], s3_cfg["secret_key"])

    run_id = uuid.uuid4().hex[:8]
    tmpdir_obj = tempfile.TemporaryDirectory(prefix=f"stream-chaos-{run_id}-")
    work = Path(tmpdir_obj.name)
    procs: list[tuple[str, subprocess.Popen[str], Path]] = []
    proxy_server: ThreadingHTTPServer | None = None
    failed = False

    try:
        storage_root = None if s3_cfg else (work / "storage")
        if storage_root:
            storage_root.mkdir(parents=True, exist_ok=True)
        staging_dir = work / "staging"
        worker_staging_dir = work / "worker_staging"
        staging_dir.mkdir(parents=True, exist_ok=True)
        worker_staging_dir.mkdir(parents=True, exist_ok=True)

        db_url = args.database_url or f"sqlite://{(work / 'chaos.db').as_posix()}?mode=rwc"
        is_postgres = db_url.startswith("postgres://") or db_url.startswith("postgresql://")
        mode_desc = f"{'Postgres' if is_postgres else 'SQLite-WAL'} + {'S3/MinIO' if s3_cfg else 'LocalFS'}"
        log(f"Starting 3-plane chaos suite (run_id={run_id}, backend={mode_desc})")

        cp1_port, cp2_port = pick_free_port(), pick_free_port()
        pb1_port, pb2_port = pick_free_port(), pick_free_port()
        proxy_port = pick_free_port()

        base_env = {
            "PATH": os.environ.get("PATH", ""),
            "HOME": os.environ.get("HOME", str(work)),
            "TMPDIR": str(work),
            "RUST_LOG": "info",
            "STREAM_MASTER_KEY": MASTER_KEY,
            "STREAM_WORKER_CONTROL_TOKEN": WORKER_CONTROL_TOKEN,
        }
        if s3_cfg:
            base_env["AWS_ACCESS_KEY_ID"] = s3_cfg["access_key"]
            base_env["AWS_SECRET_ACCESS_KEY"] = s3_cfg["secret_key"]
            base_env["AWS_EC2_METADATA_DISABLED"] = "true"

        def _spawn(name: str, cmd: list[str], cwd: Path, env: dict[str, str]) -> subprocess.Popen[str]:
            cwd.mkdir(parents=True, exist_ok=True)
            log_path = work / f"{name}.log"
            fh = log_path.open("w", encoding="utf-8")
            proc = subprocess.Popen(cmd, cwd=str(cwd), env=env, stdout=fh, stderr=subprocess.STDOUT, text=True)
            fh.close()
            procs.append((name, proc, log_path))
            return proc

        configs: dict[str, Path] = {}
        for name, port in [("cp_a", cp1_port), ("cp_b", cp2_port), ("pb_1", pb1_port), ("pb_2", pb2_port)]:
            cfg_path = work / f"{name}.toml"
            cfg_path.write_text(render_toml_config(port, db_url, staging_dir, storage_root, s3_cfg), encoding="utf-8")
            configs[name] = cfg_path

        cp_a_url = f"http://127.0.0.1:{cp1_port}"
        cp_b_url = f"http://127.0.0.1:{cp2_port}"
        pb_1_url = f"http://127.0.0.1:{pb1_port}"
        pb_2_url = f"http://127.0.0.1:{pb2_port}"
        proxy_url = f"http://127.0.0.1:{proxy_port}"

        log("Launching Control Plane Replica A (runs migrations first)...")
        cp_a_proc = _spawn("cp_a", [str(cp_bin), "--config", str(configs["cp_a"]), "--web-dir", str(WEB_DIR)], work / "run_cp_a", base_env)
        wait_ready(cp_a_url, "cp_a", cp_a_proc)

        log("Launching Control Plane Replica B & 2x Playback Replicas...")
        cp_b_proc = _spawn("cp_b", [str(cp_bin), "--config", str(configs["cp_b"]), "--web-dir", str(WEB_DIR)], work / "run_cp_b", base_env)
        pb_1_proc = _spawn("pb_1", [str(pb_bin), "--config", str(configs["pb_1"])], work / "run_pb_1", base_env)
        pb_2_proc = _spawn("pb_2", [str(pb_bin), "--config", str(configs["pb_2"])], work / "run_pb_2", base_env)
        wait_ready(cp_b_url, "cp_b", cp_b_proc)
        wait_ready(pb_1_url, "pb_1", pb_1_proc)
        wait_ready(pb_2_url, "pb_2", pb_2_proc)

        proxy_state = ProxyState(
            cp_targets=[("127.0.0.1", cp1_port), ("127.0.0.1", cp2_port)],
            pb_targets=[("127.0.0.1", pb1_port), ("127.0.0.1", pb2_port)],
        )
        proxy_server = ThreadingHTTPServer(("127.0.0.1", proxy_port), make_proxy_handler(proxy_state))
        proxy_thread = threading.Thread(target=proxy_server.serve_forever, daemon=True)
        proxy_thread.start()
        log(f"Round-robin reverse proxy listening on {proxy_url} -> CP[{cp1_port},{cp2_port}] PB[{pb1_port},{pb2_port}]")

        # ------------------------------------------------------------------
        # Scenario 1: Plane Isolation + Cross-Replica Policy & Key Revocation
        # ------------------------------------------------------------------
        log("[STEP 1] Verifying plane route isolation on Control Plane and Playback Replica 2...")
        for method, path in [
            ("GET", "/v1/admin/overview"),
            ("GET", "/v1/videos"),
            ("POST", "/v1/internal/workers/jobs/claim"),
            ("GET", "/admin/"),
        ]:
            st, _, _ = http_call(f"{pb_2_url}{path}", method=method)
            assert st == 404, f"expected 404 for {method} {path} on playback replica, got {st}"
        st, _, _ = http_call(f"{cp_a_url}/streams/nonexistent/master.m3u8")
        assert st == 404, f"expected 404 for /streams/* on control-plane, got {st}"

        log("[STEP 2] Creating API key on Replica A & verifying convergence on Replica B...")
        _, _, created_key = http_json(
            f"{cp_a_url}/v1/admin/auth/keys",
            method="POST",
            json_body={"name": f"chaos-key-{run_id}", "roles": ["uploader", "viewer"], "tenant_id": "tenant-e2e"},
            headers={"X-API-Key": BOOTSTRAP_ADMIN_KEY},
            expected_status=200,
        )
        key_id = str(created_key["api_key"]["id"])
        ephemeral_secret = str(created_key["secret"])
        http_json(f"{cp_a_url}/v1/videos", headers={"X-API-Key": ephemeral_secret}, expected_status=200)

        deadline = time.monotonic() + args.sync_timeout_secs
        while time.monotonic() < deadline:
            st, _, _ = http_call(f"{cp_b_url}/v1/videos", headers={"X-API-Key": ephemeral_secret})
            if st == 200:
                break
            time.sleep(0.5)
        else:
            raise TimeoutError(f"Replica B did not accept new API key within {args.sync_timeout_secs}s")

        # Confirm Playback Replica 2 currently allows public stream access (404 missing video, not 401)
        st_pub, _, _ = http_call(f"{pb_2_url}/streams/probe_vid_{run_id}/master.m3u8")
        assert st_pub == 404, f"expected 404 in initial public stream mode, got {st_pub}"

        log("[STEP 3] Mutating RuntimePolicy, flipping allow_public_streams=false & revoking API key on Replica A...")
        runtime_policy_yaml = (
            "api_version: streamstudio.io/v1alpha2\n"
            "kind: RuntimePolicy\n"
            "metadata:\n"
            "  name: chaos-runtime\n"
            "spec:\n"
            "  auth_idp:\n"
            "    mode: api_key\n"
            "  media_defaults:\n"
            '    profiles: ["360p", "480p", "720p"]\n'
            "    remux_if_compatible: false\n"
            "    encryption_mode: none\n"
            "    encode_preset: veryslow\n"
            "    ffmpeg_threads: 1\n"
            "    segment_duration_secs: 2\n"
            "    gop_size: 48\n"
            "  playback_plane:\n"
            "    auth_mode: api_key\n"
            "    cookie_enabled: true\n"
            "    suppress_unsigned_direct_urls: true\n"
        )
        _, _, batch_resp = http_json(
            f"{cp_a_url}/v1/admin/manifests/batch",
            method="POST",
            raw_body=runtime_policy_yaml.encode("utf-8"),
            headers={"X-API-Key": BOOTSTRAP_ADMIN_KEY, "Content-Type": "application/yaml"},
            expected_status=200,
        )
        assert batch_resp["runtime_policy"]["abr_player"]["direct_segment_uris"] is False

        _, _, auth_policy_resp = http_json(
            f"{cp_a_url}/v1/admin/auth/policy",
            method="PUT",
            json_body={"mode": "api_key", "allow_public_streams": False, "playback_token_ttl_secs": 3600},
            headers={"X-API-Key": BOOTSTRAP_ADMIN_KEY},
            expected_status=200,
        )
        assert auth_policy_resp["allow_public_streams"] is False

        http_json(
            f"{cp_a_url}/v1/admin/auth/keys/{key_id}",
            method="DELETE",
            headers={"X-API-Key": BOOTSTRAP_ADMIN_KEY},
            expected_status=200,
        )
        st_a_rev, _, _ = http_call(f"{cp_a_url}/v1/videos", headers={"X-API-Key": ephemeral_secret})
        assert st_a_rev == 401, f"Replica A should immediately reject revoked key, got {st_a_rev}"

        log(f"[STEP 4] Waiting for Replica B & Playback Replica 2 convergence (timeout={args.sync_timeout_secs}s)...")
        t_sync_start = time.monotonic()
        converged = False
        while time.monotonic() < t_sync_start + args.sync_timeout_secs:
            st_b_rev, _, _ = http_call(f"{cp_b_url}/v1/videos", headers={"X-API-Key": ephemeral_secret})
            _, _, rp_b = http_json(
                f"{cp_b_url}/v1/admin/runtime-policy",
                headers={"X-API-Key": BOOTSTRAP_ADMIN_KEY},
                expected_status=200,
            )
            _, _, ap_b = http_json(
                f"{cp_b_url}/v1/admin/auth/policy",
                headers={"X-API-Key": BOOTSTRAP_ADMIN_KEY},
                expected_status=200,
            )
            st_pb2_unauth, _, _ = http_call(f"{pb_2_url}/streams/probe_vid_{run_id}/master.m3u8")
            st_pb2_rev, _, _ = http_call(
                f"{pb_2_url}/streams/probe_vid_{run_id}/master.m3u8",
                headers={"X-API-Key": ephemeral_secret},
            )
            if (
                st_b_rev == 401
                and rp_b["abr_player"]["direct_segment_uris"] is False
                and rp_b["media"]["encode_preset"] == "veryslow"
                and ap_b["allow_public_streams"] is False
                and st_pb2_unauth == 401
                and st_pb2_rev == 401
            ):
                converged = True
                break
            time.sleep(1.0)
        assert converged, "Replica B and Playback Replica 2 did not converge on revoked key & updated policy"
        log(f"[PASS] Cross-replica convergence verified in {time.monotonic() - t_sync_start:.2f}s")

        # ------------------------------------------------------------------
        # Scenario 2: Upload -> stream-worker SIGKILL -> Lease Recovery -> Python Worker E2E
        # ------------------------------------------------------------------
        log("[STEP 5] Generating 8s 720p synthetic MP4 & uploading through round-robin proxy...")
        src_mp4 = work / "chaos_input.mp4"
        generate_test_video(src_mp4, duration_secs=8)
        video_id = upload_video_via_api(proxy_url, src_mp4, BOOTSTRAP_ADMIN_KEY, f"chaos-video-{run_id}")
        log(f"Uploaded video_id={video_id}")

        log("[STEP 6] Launching DB-less, secret-less stream-worker & killing with SIGKILL mid-job...")
        worker_env = {
            "PATH": os.environ.get("PATH", ""),
            "HOME": str(work),
            "TMPDIR": str(work),
            "RUST_LOG": "info",
            "STREAM_CONTROL_PLANE_URL": proxy_url,
            "STREAM_WORKER_CONTROL_TOKEN": WORKER_CONTROL_TOKEN,
            "STREAM_TRANSCODER__ACCEL": "cpu",
            "STREAM_TRANSCODER__RAW_STAGING_DIR": str(worker_staging_dir),
            "STREAM_TRANSCODER__MIN_FREE_STAGING_BYTES": "0",
        }
        sw_proc = _spawn("stream_worker_kill", [str(wk_bin), "--mode", "worker"], work / "run_worker", worker_env)

        claimed_worker_id: str | None = None
        claim_deadline = time.monotonic() + 30.0
        while time.monotonic() < claim_deadline:
            assert sw_proc.poll() is None, f"stream-worker exited unexpectedly with {sw_proc.returncode}"
            _, _, jobs = http_json(
                f"{cp_a_url}/v1/admin/jobs?limit=20",
                headers={"X-API-Key": BOOTSTRAP_ADMIN_KEY},
                expected_status=200,
            )
            matching = [j for j in jobs if j["video_id"] == video_id]
            if matching and matching[0]["status"] == "running" and matching[0].get("claimed_by"):
                claimed_worker_id = str(matching[0]["claimed_by"])
                assert int(matching[0]["attempt"]) == 1
                break
            time.sleep(0.1)
        assert claimed_worker_id, f"stream-worker failed to claim job for {video_id} within 30s"

        _, _, workers_list = http_json(
            f"{cp_a_url}/v1/admin/workers",
            headers={"X-API-Key": BOOTSTRAP_ADMIN_KEY},
            expected_status=200,
        )
        assert any(w["worker_id"] == claimed_worker_id for w in workers_list), (
            f"expected {claimed_worker_id} in worker_heartbeats, got {workers_list}"
        )

        os.kill(sw_proc.pid, signal.SIGKILL)
        kill_rc = sw_proc.wait(timeout=5.0)
        log(f"Sent SIGKILL to stream-worker (pid={sw_proc.pid}, worker_id={claimed_worker_id}, rc={kill_rc})")

        log(f"[STEP 7] Waiting for expired lease reclaim by MaintenanceCoordinator (timeout={args.lease_timeout_secs}s)...")
        reclaim_start = time.monotonic()
        requeued = False
        while time.monotonic() < reclaim_start + args.lease_timeout_secs:
            _, _, jobs = http_json(
                f"{cp_b_url}/v1/admin/jobs?limit=20",
                headers={"X-API-Key": BOOTSTRAP_ADMIN_KEY},
                expected_status=200,
            )
            matching = [j for j in jobs if j["video_id"] == video_id]
            if matching and matching[0]["status"] == "queued" and matching[0].get("claimed_by") is None:
                requeued = True
                break
            time.sleep(1.0)
        assert requeued, f"job for {video_id} was not reclaimed within {args.lease_timeout_secs}s"
        log(f"[PASS] Stale lease reclaimed back to queued in {time.monotonic() - reclaim_start:.2f}s")

        _, _, timeline = http_json(
            f"{cp_a_url}/v1/admin/videos/{video_id}/timeline",
            headers={"X-API-Key": BOOTSTRAP_ADMIN_KEY},
            expected_status=200,
        )
        assert any(entry.get("stage") == "lease_recovery" for entry in timeline.get("logs", [])), (
            f"expected lease_recovery execution log in timeline: {timeline.get('logs')}"
        )

        log("[STEP 8] Running DB-less, secret-less custom Python worker (--once) through round-robin proxy...")
        py_worker_id = f"byo-py-{run_id}"
        py_env = {"PATH": os.environ.get("PATH", ""), "TMPDIR": str(work)}
        py_res = subprocess.run(
            [
                sys.executable, "-B", str(CUSTOM_WORKER_PATH),
                "--control-plane-url", proxy_url,
                "--token", WORKER_CONTROL_TOKEN,
                "--worker-id", py_worker_id,
                "--once",
            ],
            cwd=str(work),
            env=py_env,
            shell=False,
            capture_output=True,
            text=True,
            timeout=120.0,
        )
        if py_res.returncode != 0:
            raise RuntimeError(f"custom Python worker failed ({py_res.returncode}):\nSTDOUT:{py_res.stdout}\nSTDERR:{py_res.stderr}")
        log(f"Custom Python worker output: {py_res.stdout.strip()}")

        _, _, video_meta = http_json(
            f"{cp_b_url}/v1/videos/{video_id}",
            headers={"X-API-Key": BOOTSTRAP_ADMIN_KEY},
            expected_status=200,
        )
        assert video_meta["status"] == "ready", f"expected ready video, got {video_meta}"
        assert video_meta["direct_hls_url"] is None, f"expected direct_hls_url=None in private mode, got {video_meta['direct_hls_url']}"
        assert video_meta.get("playback_token"), "expected signed playback_token in private mode"
        assert video_meta.get("renditions") and len(video_meta["renditions"]) >= 1
        assert video_meta.get("poster_url") == f"/streams/{video_id}/poster.jpg"

        _, _, jobs_done = http_json(
            f"{cp_a_url}/v1/admin/jobs?limit=20",
            headers={"X-API-Key": BOOTSTRAP_ADMIN_KEY},
            expected_status=200,
        )
        done_job = next(j for j in jobs_done if j["video_id"] == video_id)
        assert done_job["status"] == "completed" and int(done_job["attempt"]) == 2

        _, _, workers_after = http_json(
            f"{cp_a_url}/v1/admin/workers",
            headers={"X-API-Key": BOOTSTRAP_ADMIN_KEY},
            expected_status=200,
        )
        assert any(w["worker_id"] == py_worker_id and w["executor_kind"] == "custom_python" for w in workers_after)

        # ------------------------------------------------------------------
        # Scenario 3: Private Stream Security & All 3 Auth Flows on Playback Replica 2
        # ------------------------------------------------------------------
        log("[STEP 9] Testing private playback denials and Cookie / Header / ?token= auth on Playback Replica 2...")
        st_unauth, _, _ = http_call(f"{pb_2_url}/streams/{video_id}/master.m3u8")
        assert st_unauth == 401, f"expected 401 unauthenticated master.m3u8, got {st_unauth}"
        st_rev, _, _ = http_call(f"{pb_2_url}/streams/{video_id}/master.m3u8", headers={"X-API-Key": ephemeral_secret})
        assert st_rev == 401, f"expected 401 with revoked API key, got {st_rev}"

        # 1) POST /v1/videos/{id}/playback-session -> stream_pb HttpOnly Cookie
        _, sess_hdrs, _ = http_call(
            f"{proxy_url}/v1/videos/{video_id}/playback-session",
            method="POST",
            raw_body=b"",
            headers={"X-API-Key": BOOTSTRAP_ADMIN_KEY},
        )
        cookie_tok, raw_set_cookie = extract_cookie_value(sess_hdrs, "stream_pb")
        assert "httponly" in raw_set_cookie.lower() and f"path=/streams/{video_id}" in raw_set_cookie.lower(), (
            f"unexpected Set-Cookie flags: {raw_set_cookie!r}"
        )

        st_ck_m, _, ck_master = http_call(
            f"{pb_2_url}/streams/{video_id}/master.m3u8",
            headers={"Cookie": f"stream_pb={cookie_tok}"},
        )
        assert st_ck_m == 200 and b"v_360p/prog.m3u8" in ck_master

        st_ck_p, _, ck_prog = http_call(
            f"{pb_2_url}/streams/{video_id}/v_360p/prog.m3u8",
            headers={"Cookie": f"stream_pb={cookie_tok}"},
        )
        assert st_ck_p == 200 and b"init.mp4" in ck_prog and b"seg_00000.m4s" in ck_prog

        st_ck_s, _, ck_seg = http_call(
            f"{pb_2_url}/streams/{video_id}/v_360p/seg_00000.m4s",
            headers={"Cookie": f"stream_pb={cookie_tok}"},
        )
        assert st_ck_s == 200 and len(ck_seg) > 0

        st_poster, _, poster_bytes = http_call(
            f"{pb_2_url}/streams/{video_id}/poster.jpg",
            headers={"Cookie": f"stream_pb={cookie_tok}"},
        )
        assert st_poster == 200 and poster_bytes.startswith(b"\xff\xd8")

        # 2) X-Playback-Token header
        st_hdr_m, _, hdr_master = http_call(
            f"{pb_2_url}/streams/{video_id}/master.m3u8",
            headers={"X-Playback-Token": cookie_tok},
        )
        assert st_hdr_m == 200 and b"v_360p/prog.m3u8" in hdr_master
        _, _, abr_json = http_json(
            f"{pb_2_url}/v1/videos/{video_id}/abr-config",
            headers={"X-Playback-Token": cookie_tok},
            expected_status=200,
        )
        assert abr_json["video_id"] == video_id

        # 3) ?token= query parameter propagation
        pb_tok = str(video_meta["playback_token"])
        st_q_m, _, q_master = http_call(f"{pb_2_url}/streams/{video_id}/master.m3u8?token={urllib.parse.quote(pb_tok)}")
        assert st_q_m == 200
        q_master_text = q_master.decode("utf-8")
        child_line = next(ln.strip() for ln in q_master_text.splitlines() if ln.strip() and not ln.strip().startswith("#"))
        assert "token=" in child_line, f"expected propagated ?token= in master.m3u8 child URI: {child_line!r}"
        st_q_p, _, q_prog = http_call(f"{pb_2_url}/streams/{video_id}/{child_line}")
        assert st_q_p == 200
        seg_line = next(ln.strip() for ln in q_prog.decode("utf-8").splitlines() if "seg_00000.m4s" in ln)
        assert "token=" in seg_line, f"expected propagated ?token= in media playlist segment: {seg_line!r}"
        st_q_s, _, q_seg = http_call(f"{pb_2_url}/streams/{video_id}/v_360p/{seg_line}")
        assert st_q_s == 200 and len(q_seg) > 0

        # Also route one playback check through round-robin proxy so both pb_1 & pb_2 serve traffic
        st_proxy_pb, _, _ = http_call(f"{proxy_url}/streams/{video_id}/master.m3u8?token={urllib.parse.quote(pb_tok)}")
        assert st_proxy_pb == 200
        st_proxy_pb2, _, _ = http_call(f"{proxy_url}/streams/{video_id}/master.m3u8?token={urllib.parse.quote(pb_tok)}")
        assert st_proxy_pb2 == 200

        log("[STEP 10] Verifying video deletion propagation & round-robin proxy load distribution...")
        st_del, _, _ = http_call(f"{cp_a_url}/v1/videos/{video_id}", method="DELETE", headers={"X-API-Key": BOOTSTRAP_ADMIN_KEY})
        assert st_del == 204, f"expected 204 on DELETE /v1/videos/{video_id}, got {st_del}"
        st_gone, _, _ = http_call(f"{cp_b_url}/v1/videos/{video_id}", headers={"X-API-Key": BOOTSTRAP_ADMIN_KEY})
        assert st_gone == 404, f"expected 404 on deleted video via Replica B, got {st_gone}"

        assert all(h > 0 for h in proxy_state.cp_hits), f"expected traffic across both CP replicas: {proxy_state.cp_hits}"
        assert all(h > 0 for h in proxy_state.pb_hits), f"expected traffic across both PB replicas: {proxy_state.pb_hits}"
        log(f"[PASS] All 3-plane chaos scenarios succeeded! proxy hits CP={proxy_state.cp_hits} PB={proxy_state.pb_hits}")
    except Exception:
        failed = True
        raise
    finally:
        if proxy_server is not None:
            try:
                proxy_server.shutdown()
                proxy_server.server_close()
            except Exception:
                pass
        for name, proc, _ in procs:
            if proc.poll() is None:
                proc.terminate()
        for name, proc, _ in procs:
            if proc.poll() is None:
                try:
                    proc.wait(timeout=5.0)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=3.0)
        if failed or args.verbose:
            for name, _, log_path in procs:
                if log_path.is_file():
                    tail = "\n".join(log_path.read_text(encoding="utf-8", errors="replace").splitlines()[-40:])
                    print(f"\n--- {name} log tail ---\n{tail}", file=sys.stderr)
        if args.keep_artifacts:
            log(f"Preserved artifacts in {work}")
        else:
            tmpdir_obj.cleanup()


def run_self_test() -> int:
    assert is_playback_path("/streams/v1/master.m3u8")
    assert is_playback_path("/watch/v1")
    assert is_playback_path("/v1/videos/v1/abr-config")
    assert not is_playback_path("/v1/videos/v1")
    assert not is_playback_path("/v1/admin/overview")
    assert not is_playback_path("/v1/internal/workers/jobs/claim")

    ps = ProxyState([("127.0.0.1", 8081), ("127.0.0.1", 8082)], [("127.0.0.1", 8091), ("127.0.0.1", 8092)])
    assert ps.next_upstream("/v1/videos") == ("127.0.0.1", 8081)
    assert ps.next_upstream("/v1/videos") == ("127.0.0.1", 8082)
    assert ps.next_upstream("/streams/v1/master.m3u8") == ("127.0.0.1", 8091)
    assert ps.next_upstream("/streams/v1/master.m3u8") == ("127.0.0.1", 8092)
    assert ps.cp_hits == [1, 1] and ps.pb_hits == [1, 1]

    tok, raw = extract_cookie_value([("Set-Cookie", "stream_pb=123.abc; Path=/streams/v1; HttpOnly; SameSite=Lax")], "stream_pb")
    assert tok == "123.abc" and "HttpOnly" in raw
    toml_txt = render_toml_config(8080, "sqlite:///tmp/test.db", Path("/tmp/stg"), Path("/tmp/store"), None)
    assert 'mode = "api_key"' in toml_txt and BOOTSTRAP_ADMIN_KEY in toml_txt
    print("e2e_three_plane_chaos.py --self-test: OK")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Multi-replica 3-plane chaos and BYO Python worker E2E suite")
    parser.add_argument("--database-url", default=os.environ.get("E2E_DATABASE_URL") or os.environ.get("STREAM_DATABASE__URL", ""))
    parser.add_argument("--s3-endpoint", default=os.environ.get("E2E_S3_ENDPOINT", ""))
    parser.add_argument("--s3-bucket", default=os.environ.get("E2E_S3_BUCKET", ""))
    parser.add_argument("--s3-region", default=os.environ.get("E2E_S3_REGION", "us-east-1"))
    parser.add_argument("--s3-access-key", default=os.environ.get("E2E_S3_ACCESS_KEY", ""))
    parser.add_argument("--s3-secret-key", default=os.environ.get("E2E_S3_SECRET_KEY", ""))
    parser.add_argument("--bin-dir", default=str(REPO_ROOT / "target" / "debug"))
    parser.add_argument("--sync-timeout-secs", type=float, default=75.0)
    parser.add_argument("--lease-timeout-secs", type=float, default=95.0)
    parser.add_argument("--keep-artifacts", action="store_true")
    parser.add_argument("--verbose", action="store_true")
    parser.add_argument("--self-test", action="store_true")
    args = parser.parse_args()

    if args.self_test:
        return run_self_test()
    run_chaos_suite(args)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
