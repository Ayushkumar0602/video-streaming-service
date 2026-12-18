#!/usr/bin/env python3
"""Minimal DB-less, secret-less custom HTTP worker reference for /v1/internal/workers/*."""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path, PurePosixPath
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
from typing import Any
import urllib.error
import urllib.parse
import urllib.request

FORBIDDEN_CHARS = set("\\?#&=\r\n\t\0")
_SHUTDOWN_REQUESTED = threading.Event()


class JobCancelledError(RuntimeError):
    """Raised when the Control Plane signals cooperative cancellation via heartbeat."""


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    """Refuses 3xx HTTP redirects so signed URLs or tokens cannot be redirected off-origin."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):  # type: ignore[override]
        raise urllib.error.HTTPError(
            req.full_url,
            code,
            f"HTTP redirect ({code}) rejected by custom-python-worker",
            headers,
            fp,
        )


_HTTP_OPENER = urllib.request.build_opener(_NoRedirectHandler())


def validate_safe_id(raw: str, label: str) -> str:
    val = raw.strip()
    if (
        not val
        or val in (".", "..")
        or "/" in val
        or ".." in val
        or any(c in FORBIDDEN_CHARS or c.isspace() or ord(c) < 32 for c in val)
    ):
        raise ValueError(f"invalid {label}: {raw!r}")
    return val


def validate_rel_path(rel_path: str) -> str:
    if (
        not rel_path
        or rel_path.startswith("/")
        or any(c in FORBIDDEN_CHARS or c.isspace() or ord(c) < 32 for c in rel_path)
    ):
        raise ValueError(f"invalid relative path: {rel_path!r}")
    parts = PurePosixPath(rel_path).parts
    if not parts or any(p in ("", ".", "..", "/") for p in parts):
        raise ValueError(f"path traversal rejected: {rel_path!r}")
    return "/".join(parts)


def normalize_headers(raw: Any) -> dict[str, str]:
    if not raw:
        return {}
    if isinstance(raw, dict):
        return {str(k): str(v) for k, v in raw.items()}
    return {str(p[0]): str(p[1]) for p in raw if isinstance(p, (list, tuple)) and len(p) == 2}


def resolve_url(base_url: str, maybe_rel: str) -> str:
    parsed = urllib.parse.urlparse(maybe_rel)
    if parsed.scheme in ("http", "https") and parsed.netloc:
        return maybe_rel
    if parsed.scheme:
        raise ValueError(f"unsupported URL scheme: {maybe_rel!r}")
    return urllib.parse.urljoin(base_url.rstrip("/") + "/", maybe_rel.lstrip("/"))


def http_req(
    url: str,
    method: str = "GET",
    json_body: Any = None,
    data: bytes | None = None,
    headers: dict[str, str] | None = None,
    token: str | None = None,
    timeout: float = 60.0,
) -> tuple[int, bytes]:
    hdrs = dict(headers or {})
    if json_body is not None:
        data = json.dumps(json_body).encode("utf-8")
        hdrs.setdefault("Content-Type", "application/json")
    if token:
        hdrs["Authorization"] = f"Bearer {token}"
    req = urllib.request.Request(url, data=data, headers=hdrs, method=method)
    try:
        with _HTTP_OPENER.open(req, timeout=timeout) as resp:
            return resp.status, resp.read()
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace") if exc.fp else ""
        raise RuntimeError(f"HTTP {exc.code} {method} {url}: {body}") from exc


def http_json(
    url: str,
    method: str = "GET",
    payload: Any = None,
    token: str | None = None,
    timeout: float = 30.0,
) -> tuple[int, Any]:
    status, raw = http_req(
        url,
        method=method,
        json_body=payload,
        headers={"Accept": "application/json"},
        token=token,
        timeout=timeout,
    )
    return status, json.loads(raw.decode("utf-8")) if raw else None


def _ensure_not_cancelled(cancel_ev: threading.Event | None, detail: str) -> None:
    if _SHUTDOWN_REQUESTED.is_set() or (cancel_ev is not None and cancel_ev.is_set()):
        raise JobCancelledError(detail)


def download_source(
    base_url: str,
    manifest: dict[str, Any],
    dest: Path,
    max_bytes: int = 64 * 1024**3,
    cancel_ev: threading.Event | None = None,
) -> None:
    job_id = validate_safe_id(str(manifest["job_id"]), "job_id")
    job_token = str(manifest["lease_token"])
    _ensure_not_cancelled(cancel_ev, "job cancelled before source download")
    src_url = manifest.get("source_get_url")
    headers: dict[str, str] = {}
    if src_url:
        url = resolve_url(base_url, str(src_url))
        parsed = urllib.parse.urlparse(url)
        if parsed.netloc == urllib.parse.urlparse(base_url).netloc and "token=" not in parsed.query:
            headers["Authorization"] = f"Bearer {job_token}"
    else:
        url = f"{base_url}/v1/internal/workers/jobs/{job_id}/source"
        headers["Authorization"] = f"Bearer {job_token}"

    try:
        with _HTTP_OPENER.open(urllib.request.Request(url, headers=headers), timeout=120.0) as resp, dest.open("wb") as out:
            cl = resp.headers.get("Content-Length")
            if cl and cl.isdigit() and int(cl) > max_bytes:
                raise RuntimeError(f"source Content-Length {cl} exceeds limit {max_bytes}")
            copied = 0
            while True:
                _ensure_not_cancelled(cancel_ev, "job cancelled during source download")
                chunk = resp.read(65536)
                if not chunk:
                    break
                copied += len(chunk)
                if copied > max_bytes:
                    raise RuntimeError(f"source download exceeded limit {max_bytes} bytes")
                out.write(chunk)
    except BaseException:
        try:
            dest.unlink(missing_ok=True)
        except OSError:
            pass
        raise


def run_cmd(cmd: list[str], cancel_ev: threading.Event, timeout: float = 600.0) -> None:
    """Runs an external media command without PIPE deadlocks or leaked child processes."""
    with tempfile.NamedTemporaryFile(mode="w+b", prefix="pyworker-cmd-", suffix=".log") as log_file:
        proc = subprocess.Popen(
            cmd,
            shell=False,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=log_file,
        )
        deadline = time.monotonic() + timeout
        try:
            while proc.poll() is None:
                _ensure_not_cancelled(cancel_ev, "job cancelled via heartbeat or worker shutdown")
                if time.monotonic() > deadline:
                    raise TimeoutError(f"command timed out: {cmd[0]}")
                time.sleep(0.2)
            rc = proc.wait()
            if rc != 0:
                log_file.seek(max(0, log_file.tell() - 4096))
                tail = log_file.read().decode("utf-8", errors="replace").strip()
                raise RuntimeError(f"{cmd[0]} exited {rc}: {tail}")
        finally:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=3.0)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=2.0)


def probe_video(src_path: Path) -> tuple[float, int, int, bool]:
    res = subprocess.run(
        ["ffprobe", "-v", "error", "-print_format", "json", "-show_format", "-show_streams", str(src_path)],
        shell=False,
        check=True,
        capture_output=True,
        text=True,
        timeout=30.0,
    )
    info = json.loads(res.stdout)
    vs = [s for s in info.get("streams", []) if s.get("codec_type") == "video"]
    if not vs:
        raise RuntimeError("source contains no video stream")
    dur = float(info.get("format", {}).get("duration") or vs[0].get("duration") or 0.0)
    return dur, int(vs[0]["width"]), int(vs[0]["height"]), any(s.get("codec_type") == "audio" for s in info.get("streams", []))


def start_heartbeat(
    base: str,
    manifest: dict[str, Any],
    worker_id: str,
    work: Path,
    stop_ev: threading.Event,
    cancel_ev: threading.Event,
) -> threading.Thread:
    job_id, job_token = validate_safe_id(str(manifest["job_id"]), "job_id"), str(manifest["lease_token"])
    lease_secs = max(5, int(manifest.get("lease_secs") or 60))
    cb = (manifest.get("callbacks") or {}).get("heartbeat_url")
    hb_url = resolve_url(base, cb) if cb else f"{base}/v1/internal/workers/jobs/{job_id}/heartbeat"
    interval = max(1.0, min(15.0, lease_secs / 3.0))

    def _loop() -> None:
        while not stop_ev.wait(interval):
            usage = shutil.disk_usage(work)
            payload = {
                "worker_id": worker_id,
                "hostname": socket.gethostname(),
                "worker_mode": "worker-http",
                "executor_kind": "custom_python",
                "accel": "cpu",
                "active_jobs": 1,
                "max_concurrent_jobs": 1,
                "free_staging_bytes": usage.free,
                "total_staging_bytes": usage.total,
                "lease_secs": lease_secs,
                "lease_token": job_token,
            }
            try:
                _, body = http_json(hb_url, method="POST", payload=payload, token=job_token, timeout=10.0)
                if isinstance(body, dict) and body.get("status") == "cancel":
                    cancel_ev.set()
                    return
            except Exception as exc:
                print(f"[worker] heartbeat warning for {job_id}: {exc}", file=sys.stderr)

    t = threading.Thread(target=_loop, daemon=True)
    t.start()
    return t


def process_job(base: str, manifest: dict[str, Any], worker_id: str) -> None:
    job_id = validate_safe_id(str(manifest["job_id"]), "job_id")
    video_id = validate_safe_id(str(manifest["video_id"]), "video_id")
    ext = validate_safe_id(str(manifest.get("source_ext") or "mp4").lstrip("."), "source_ext")
    attempt, job_token, callbacks = int(manifest.get("attempt") or 1), str(manifest["lease_token"]), manifest.get("callbacks") or {}
    if manifest.get("encryption"):
        raise RuntimeError("reference python worker supports clear (encryption_mode='none') jobs only")

    with tempfile.TemporaryDirectory(prefix=f"pyworker-{job_id}-") as tmp:
        work, stop_ev, cancel_ev = Path(tmp), threading.Event(), threading.Event()
        hb = start_heartbeat(base, manifest, worker_id, work, stop_ev, cancel_ev)
        timings: dict[str, int] = {}
        upload_started = False
        try:
            t0 = time.monotonic()
            src = work / f"source.{ext}"
            download_source(base, manifest, src, cancel_ev=cancel_ev)
            timings["download"] = int((time.monotonic() - t0) * 1000)
            dur, src_w, src_h, has_audio = probe_video(src)
            try:
                http_json(
                    resolve_url(base, callbacks.get("progress_url") or f"/v1/internal/workers/jobs/{job_id}/progress"),
                    method="POST",
                    payload={"worker_id": worker_id, "attempt": attempt, "progress_pct": 25, "stage_detail": "transcoding"},
                    token=job_token,
                    timeout=10.0,
                )
            except Exception:
                pass
            t2 = time.monotonic()
            cmaf_dir, rung_dir = work / "cmaf", work / "cmaf" / "v_360p"
            rung_dir.mkdir(parents=True, exist_ok=True)
            run_cmd([
                "ffmpeg", "-y", "-hide_banner", "-loglevel", "error", "-i", str(src), "-map", "0:v:0", *(["-map", "0:a:0"] if has_audio else []),
                "-vf", "scale=w=min(640\\,iw):h=min(360\\,ih):force_original_aspect_ratio=decrease:force_divisible_by=2",
                "-c:v", "libx264", "-preset", "veryfast", "-pix_fmt", "yuv420p", "-b:v", "800k", "-maxrate", "800k", "-bufsize", "1600k", "-g", "48", "-keyint_min", "48", "-sc_threshold", "0",
                *(["-c:a", "aac", "-b:a", "128k", "-ac", "2", "-ar", "48000"] if has_audio else []),
                "-f", "hls", "-hls_time", "2", "-hls_segment_type", "fmp4", "-hls_playlist_type", "vod", "-hls_flags", "independent_segments",
                "-hls_fmp4_init_filename", "init.mp4", "-hls_segment_filename", str(rung_dir / "seg_%05d.m4s"), str(rung_dir / "prog.m3u8"),
            ], cancel_ev)
            ratio = min(640.0 / max(src_w, 1), 360.0 / max(src_h, 1), 1.0)
            out_w, out_h = max(2, int(round(src_w * ratio)) & ~1), max(2, int(round(src_h * ratio)) & ~1)
            codecs, bw = ("avc1.64001f,mp4a.40.2", 928000) if has_audio else ("avc1.64001f", 800000)
            (cmaf_dir / "master.m3u8").write_text(
                f'#EXTM3U\n#EXT-X-VERSION:7\n#EXT-X-INDEPENDENT-SEGMENTS\n#EXT-X-STREAM-INF:BANDWIDTH={bw},RESOLUTION={out_w}x{out_h},CODECS="{codecs}"\nv_360p/prog.m3u8\n',
                encoding="utf-8",
            )
            poster = work / "poster.jpg"
            run_cmd(["ffmpeg", "-y", "-hide_banner", "-loglevel", "error", "-i", str(src), "-frames:v", "1", "-q:v", "4", str(poster)], cancel_ev, timeout=30.0)
            timings["transcode"] = int((time.monotonic() - t2) * 1000)

            t3 = time.monotonic()
            items = [(f"videos/{video_id}/cmaf/{validate_rel_path(p.relative_to(cmaf_dir).as_posix())}", p) for p in sorted(cmaf_dir.rglob("*")) if p.is_file()]
            cmaf_bytes = sum(p.stat().st_size for _, p in items)
            poster_key = f"videos/{video_id}/thumbnails/poster.jpg"
            items.append((poster_key, poster))
            presign_url = resolve_url(base, callbacks.get("presign_uploads_url") or f"/v1/internal/workers/jobs/{job_id}/presign-uploads")
            _, presigned = http_json(presign_url, method="POST", payload={"keys": [k for k, _ in items], "worker_id": worker_id, "attempt": attempt}, token=job_token)
            targets = {t["key"]: t for t in (presigned or {}).get("targets", []) if isinstance(t, dict) and "key" in t}
            upload_started = True
            for key, local_file in items:
                if cancel_ev.is_set() or _SHUTDOWN_REQUESTED.is_set():
                    raise JobCancelledError("job cancelled before completing uploads")
                target = targets.get(key)
                if target and target.get("put_url"):
                    hdrs = normalize_headers(target.get("headers"))
                    hdrs.setdefault("Content-Type", "application/octet-stream")
                    http_req(resolve_url(base, str(target["put_url"])), method="PUT", data=local_file.read_bytes(), headers=hdrs, timeout=120.0)
                else:
                    rel_under_video = validate_rel_path(key[len(f"videos/{video_id}/"):])
                    http_req(f"{base}/v1/internal/workers/jobs/{job_id}/object/{rel_under_video}", method="PUT", data=local_file.read_bytes(), headers={"Content-Type": "application/octet-stream"}, token=job_token, timeout=120.0)
            timings["upload"] = int((time.monotonic() - t3) * 1000)

            complete_url = resolve_url(base, callbacks.get("complete_url") or f"/v1/internal/workers/jobs/{job_id}/complete")
            report = {
                "ok": True,
                "duration_secs": dur,
                "source_width": src_w,
                "source_height": src_h,
                "has_dash": False,
                "poster_key": poster_key,
                "encryption_mode": "none",
                "worker_id": worker_id,
                "attempt": attempt,
                "stage_timings_ms": timings,
                "renditions": [{
                    "id": f"ren_{video_id}_360p",
                    "video_id": video_id,
                    "profile_name": "360p",
                    "codec": "h264",
                    "audio_codec": "aac" if has_audio else None,
                    "width": out_w,
                    "height": out_h,
                    "bitrate_kbps": 800,
                    "audio_kbps": 128 if has_audio else None,
                    "playlist_key": f"videos/{video_id}/cmaf/v_360p/prog.m3u8",
                    "size_bytes": cmaf_bytes,
                    "created_at": datetime.now(timezone.utc).isoformat(),
                }],
            }
            http_json(complete_url, method="POST", payload=report, token=job_token)
            print(f"[worker] completed job={job_id} video={video_id} attempt={attempt} files={len(items)}")
        except JobCancelledError:
            cleanup_url = resolve_url(base, callbacks.get("cleanup_url") or f"/v1/internal/workers/jobs/{job_id}/cleanup")
            try:
                http_json(
                    cleanup_url,
                    method="POST",
                    payload={"include_manifests": upload_started, "cancel": cancel_ev.is_set(), "worker_id": worker_id, "attempt": attempt},
                    token=job_token,
                    timeout=10.0,
                )
            except Exception as exc:
                print(f"[worker] cleanup warning on cancelled job {job_id}: {exc}", file=sys.stderr)
            print(f"[worker] aborted cancelled/shutting-down job={job_id}")
        except Exception as exc:
            try:
                http_json(
                    resolve_url(base, callbacks.get("fail_url") or f"/v1/internal/workers/jobs/{job_id}/fail"),
                    method="POST",
                    payload={"error": str(exc), "retryable": True, "worker_id": worker_id, "attempt": attempt},
                    token=job_token,
                    timeout=10.0,
                )
            except Exception:
                pass
            raise
        finally:
            stop_ev.set()
            hb.join(timeout=2.0)


def _install_signal_handlers() -> None:
    def _handle(signum: int, _frame: Any) -> None:
        print(f"[worker] received signal {signum}; draining gracefully...", file=sys.stderr)
        _SHUTDOWN_REQUESTED.set()

    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, _handle)


def run_self_test() -> int:
    assert validate_safe_id("job_123", "job_id") == "job_123" and validate_rel_path("v_360p/prog.m3u8") == "v_360p/prog.m3u8"
    for bad in ("", "..", "../etc/passwd", "a/../b", "/abs/path", "foo\\bar", "a?x=1"):
        for fn in (lambda b=bad: validate_safe_id(b, "id"), lambda b=bad: validate_rel_path(b)):
            try:
                fn()
            except ValueError:
                pass
            else:
                raise AssertionError(f"expected ValueError for {bad!r}")
    assert normalize_headers([["x-amz-acl", "private"], ["Content-Type", "video/mp4"]]) == {"x-amz-acl": "private", "Content-Type": "video/mp4"}
    assert normalize_headers({"authorization": "Bearer tok"}) == {"authorization": "Bearer tok"}
    assert resolve_url("http://127.0.0.1:8080", "/v1/internal/workers/jobs/j1/complete") == "http://127.0.0.1:8080/v1/internal/workers/jobs/j1/complete"
    # Verify _NoRedirectHandler rejects 3xx responses cleanly.
    req = urllib.request.Request("http://127.0.0.1:8080/redirect")
    try:
        _NoRedirectHandler().redirect_request(req, None, 302, "Found", {}, "http://169.254.169.254/")
    except urllib.error.HTTPError as exc:
        assert exc.code == 302
    else:
        raise AssertionError("expected redirect rejection")
    ev = threading.Event()
    ev.set()
    try:
        download_source("http://127.0.0.1:8080", {"job_id": "job_1", "lease_token": "tok"}, Path("/tmp/unused"), cancel_ev=ev)
    except JobCancelledError:
        pass
    else:
        raise AssertionError("expected JobCancelledError when cancel_ev is pre-set")
    print("custom-python-worker --self-test: OK")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Reference DB-less BYO Python worker for /v1/internal/workers/*")
    parser.add_argument("--control-plane-url", default=os.environ.get("STREAM_CONTROL_PLANE_URL", ""))
    parser.add_argument("--token", default=os.environ.get("STREAM_WORKER_CONTROL_TOKEN", ""))
    parser.add_argument("--worker-id", default=f"python-worker-{socket.gethostname()}-{os.getpid()}")
    parser.add_argument("--once", action="store_true", help="Claim and finish at most one job, then exit 0.")
    parser.add_argument("--poll-interval", type=float, default=2.0)
    parser.add_argument("--lease-secs", type=int, default=60)
    parser.add_argument("--self-test", action="store_true", help="Run built-in unit checks without network/ffmpeg.")
    args = parser.parse_args()
    if args.self_test:
        return run_self_test()
    if not args.control_plane_url or not args.token:
        parser.error("--control-plane-url and --token (or env vars) are required")
    if not shutil.which("ffmpeg") or not shutil.which("ffprobe"):
        print("error: 'ffmpeg' and 'ffprobe' must be installed on PATH", file=sys.stderr)
        return 1

    _install_signal_handlers()
    base = args.control_plane_url.rstrip("/")
    err_streak = 0
    while not _SHUTDOWN_REQUESTED.is_set():
        usage = shutil.disk_usage(tempfile.gettempdir())
        claim_body = {
            "worker_id": args.worker_id,
            "hostname": socket.gethostname(),
            "worker_mode": "worker-http",
            "executor_kind": "custom_python",
            "accel": "cpu",
            "max_concurrent_jobs": 1,
            "free_staging_bytes": usage.free,
            "total_staging_bytes": usage.total,
            "supports_ffmpeg": True,
            "supports_shaka": False,
            "encoder": "libx264",
            "lease_secs": max(5, args.lease_secs),
        }
        try:
            status, manifest = http_json(f"{base}/v1/internal/workers/jobs/claim", method="POST", payload=claim_body, token=args.token)
            err_streak = 0
        except Exception as exc:
            err_streak = min(err_streak + 1, 6)
            backoff = min(60.0, max(1.0, args.poll_interval) * (2 ** (err_streak - 1)))
            print(f"[worker] claim error (retrying in {backoff:.1f}s): {exc}", file=sys.stderr)
            _SHUTDOWN_REQUESTED.wait(backoff)
            continue

        if status == 204 or not manifest:
            if args.once:
                return 0
            _SHUTDOWN_REQUESTED.wait(max(0.2, args.poll_interval))
            continue

        try:
            process_job(base, manifest, args.worker_id)
        except Exception as exc:
            print(f"[worker] job failed: {exc}", file=sys.stderr)
            if args.once:
                return 1
            _SHUTDOWN_REQUESTED.wait(max(1.0, args.poll_interval))
            continue

        if args.once:
            return 0
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
