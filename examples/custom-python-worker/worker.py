#!/usr/bin/env python3
"""Minimal DB-less, secret-less custom HTTP worker reference for /v1/internal/workers/*."""

from __future__ import annotations

import argparse
import ast
from datetime import datetime, timezone
import http.client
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


class PermanentJobError(RuntimeError):
    """Raised for non-retryable job failures such as unsupported encryption or corrupt media."""


def is_retryable_job_error(exc: BaseException) -> bool:
    return not isinstance(exc, PermanentJobError)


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


def build_upload_headers(
    base_url: str,
    resolved_url: str,
    raw_headers: Any,
    job_token: str,
) -> dict[str, str]:
    hdrs = normalize_headers(raw_headers)
    hdrs.setdefault("Content-Type", "application/octet-stream")
    parsed_target = urllib.parse.urlparse(resolved_url)
    parsed_base = urllib.parse.urlparse(base_url)
    query_lower = parsed_target.query.lower()
    has_signed_query = any(
        k in query_lower
        for k in ("token=", "x-amz-signature=", "x-goog-signature=", "sig=")
    )
    if (
        parsed_target.netloc == parsed_base.netloc
        and not has_signed_query
        and not any(k.lower() == "authorization" for k in hdrs)
    ):
        hdrs["Authorization"] = f"Bearer {job_token}"
    return hdrs


def http_put_file(
    url: str,
    file_path: Path,
    headers: dict[str, str] | None = None,
    timeout: float = 120.0,
) -> tuple[int, bytes]:
    """Streams a local file over HTTP/HTTPS PUT without loading it into memory."""
    parsed = urllib.parse.urlparse(url)
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        raise ValueError(f"unsupported upload URL: {url!r}")
    size = file_path.stat().st_size
    hdrs = dict(headers or {})
    hdrs.setdefault("Content-Type", "application/octet-stream")
    hdrs["Content-Length"] = str(size)
    target = parsed.path or "/"
    if parsed.query:
        target = f"{target}?{parsed.query}"
    conn_cls = http.client.HTTPSConnection if parsed.scheme == "https" else http.client.HTTPConnection
    conn = conn_cls(parsed.netloc, timeout=timeout)
    try:
        conn.connect()
        conn.putrequest("PUT", target)
        for k, v in hdrs.items():
            conn.putheader(k, v)
        conn.endheaders()
        with file_path.open("rb") as fp:
            while True:
                chunk = fp.read(65536)
                if not chunk:
                    break
                conn.send(chunk)
        resp = conn.getresponse()
        body = resp.read(8192)
        if 300 <= resp.status < 400:
            raise RuntimeError(f"HTTP redirect ({resp.status}) rejected by custom-python-worker on PUT {url}")
        if resp.status >= 400:
            raise RuntimeError(f"HTTP {resp.status} PUT {url}: {body.decode('utf-8', errors='replace')}")
        return resp.status, body
    finally:
        conn.close()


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


def parse_ffprobe_fps(video_stream: dict[str, Any]) -> float:
    for key in ("avg_frame_rate", "r_frame_rate"):
        raw = str(video_stream.get(key) or "").strip()
        if not raw:
            continue
        try:
            if "/" in raw:
                num_s, den_s = raw.split("/", 1)
                num, den = float(num_s), float(den_s)
                if den > 0 and num > 0:
                    fps = num / den
                else:
                    continue
            else:
                fps = float(raw)
            if 1.0 <= fps <= 240.0:
                return fps
        except ValueError:
            continue
    return 30.0


def compute_gop_frames(fps: float, segment_secs: int) -> int:
    safe_fps = fps if 1.0 <= fps <= 240.0 else 30.0
    safe_seg = max(1, int(segment_secs))
    return max(1, min(600, int(round(safe_fps * safe_seg))))


def probe_video(src_path: Path) -> tuple[float, int, int, bool, float]:
    try:
        res = subprocess.run(
            ["ffprobe", "-v", "error", "-print_format", "json", "-show_format", "-show_streams", str(src_path)],
            shell=False,
            check=True,
            capture_output=True,
            text=True,
            timeout=30.0,
        )
        info = json.loads(res.stdout)
    except (subprocess.CalledProcessError, json.JSONDecodeError) as exc:
        raise PermanentJobError(f"corrupt or unreadable media input: {exc}") from exc
    vs = [s for s in info.get("streams", []) if s.get("codec_type") == "video"]
    if not vs:
        raise PermanentJobError("source contains no video stream")
    width = int(vs[0].get("width") or 0)
    height = int(vs[0].get("height") or 0)
    if width <= 0 or height <= 0:
        raise PermanentJobError(f"invalid source video dimensions: {width}x{height}")
    dur = float(info.get("format", {}).get("duration") or vs[0].get("duration") or 0.0)
    fps = parse_ffprobe_fps(vs[0])
    return dur, width, height, any(s.get("codec_type") == "audio" for s in info.get("streams", [])), fps


def _even_dims(src_w: int, src_h: int, max_w: int, max_h: int) -> tuple[int, int]:
    ratio = min(max_w / max(src_w, 1), max_h / max(src_h, 1), 1.0)
    return max(2, int(round(src_w * ratio)) & ~1), max(2, int(round(src_h * ratio)) & ~1)


def plan_abr_ladder(src_w: int, src_h: int, profiles: Any) -> list[dict[str, Any]]:
    raw_profiles = profiles if isinstance(profiles, list) and profiles else [
        {"name": "360p", "max_width": 640, "max_height": 360, "crf": 24, "maxrate_kbps": 800, "bufsize_kbps": 1600, "audio_kbps": 128}
    ]
    normalized: list[dict[str, Any]] = []
    for p in raw_profiles:
        if not isinstance(p, dict) or not p.get("name"):
            continue
        name = validate_safe_id(str(p["name"]), "profile_name")
        mw = max(2, int(p.get("max_width") or 640))
        mh = max(2, int(p.get("max_height") or 360))
        maxrate = max(64, int(p.get("maxrate_kbps") or 800))
        bufsize = max(maxrate, int(p.get("bufsize_kbps") or maxrate * 2))
        audio_kbps = max(32, int(p.get("audio_kbps") or 128))
        crf = min(51, max(12, int(p.get("crf") or 23)))
        out_w, out_h = _even_dims(src_w, src_h, mw, mh)
        normalized.append({
            "name": name,
            "max_width": mw,
            "max_height": mh,
            "width": out_w,
            "height": out_h,
            "crf": crf,
            "maxrate_kbps": maxrate,
            "bufsize_kbps": bufsize,
            "audio_kbps": audio_kbps,
        })
    normalized.sort(key=lambda r: (r["max_height"], r["max_width"]))
    non_upscaled = [r for r in normalized if r["max_height"] <= src_h and r["max_width"] <= src_w]
    if not non_upscaled:
        return normalized[:1]
    deduped: list[dict[str, Any]] = []
    seen_dims: set[tuple[int, int]] = set()
    for rung in non_upscaled:
        dims = (rung["width"], rung["height"])
        if dims not in seen_dims:
            seen_dims.add(dims)
            deduped.append(rung)
    return deduped


def build_transcode_args(
    src: Path,
    cmaf_dir: Path,
    ladder: list[dict[str, Any]],
    has_audio: bool,
    gop: int,
    seg_secs: int,
) -> list[str]:
    cmd: list[str] = ["ffmpeg", "-y", "-hide_banner", "-loglevel", "error", "-i", str(src)]
    n = len(ladder)
    if n == 1:
        r = ladder[0]
        vmap = "0:v:0"
        cmd.extend(["-vf", f"scale=w=min({r['max_width']}\\,iw):h=min({r['max_height']}\\,ih):force_original_aspect_ratio=decrease:force_divisible_by=2"])
    else:
        split_labels = "".join(f"[s{i}]" for i in range(n))
        fc_parts = [f"[0:v:0]split={n}{split_labels}"]
        for i, r in enumerate(ladder):
            fc_parts.append(
                f"[s{i}]scale=w=min({r['max_width']}\\,iw):h=min({r['max_height']}\\,ih):force_original_aspect_ratio=decrease:force_divisible_by=2[v{i}]"
            )
        cmd.extend(["-filter_complex", ";".join(fc_parts)])
        vmap = None

    for i, r in enumerate(ladder):
        rung_dir = cmaf_dir / f"v_{r['name']}"
        cmd.extend(["-map", vmap if vmap is not None else f"[v{i}]"])
        if has_audio:
            cmd.extend(["-map", "0:a:0"])
        cmd.extend([
            "-c:v", "libx264",
            "-preset", "veryfast",
            "-pix_fmt", "yuv420p",
            "-crf", str(r["crf"]),
            "-maxrate", f"{r['maxrate_kbps']}k",
            "-bufsize", f"{r['bufsize_kbps']}k",
            "-g", str(gop),
            "-keyint_min", str(gop),
            "-sc_threshold", "0",
        ])
        if has_audio:
            cmd.extend(["-c:a", "aac", "-b:a", f"{r['audio_kbps']}k", "-ac", "2", "-ar", "48000"])
        cmd.extend([
            "-f", "hls",
            "-hls_time", str(seg_secs),
            "-hls_segment_type", "fmp4",
            "-hls_playlist_type", "vod",
            "-hls_flags", "independent_segments",
            "-hls_fmp4_init_filename", "init.mp4",
            "-hls_segment_filename", str(rung_dir / "seg_%05d.m4s"),
            str(rung_dir / "prog.m3u8"),
        ])
    return cmd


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

    attempt = int(manifest.get("attempt") or 1)

    def _loop() -> None:
        while not stop_ev.wait(interval):
            try:
                usage = shutil.disk_usage(work)
                payload = {
                    "worker_id": worker_id,
                    "attempt": attempt,
                    "hostname": socket.gethostname(),
                    "worker_mode": "worker",
                    "executor_kind": "custom_python",
                    "accel": "cpu",
                    "active_jobs": 1,
                    "max_concurrent_jobs": 1,
                    "free_staging_bytes": usage.free,
                    "total_staging_bytes": usage.total,
                    "lease_secs": lease_secs,
                    "lease_token": job_token,
                }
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
        raise PermanentJobError("reference python worker supports clear (encryption_mode='none') jobs only")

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
            dur, src_w, src_h, has_audio, fps = probe_video(src)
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
            transcode_cfg = manifest.get("transcode") or {}
            seg_secs = max(1, int(transcode_cfg.get("segment_duration_secs") or 4))
            gop = compute_gop_frames(fps, seg_secs)
            ladder = plan_abr_ladder(src_w, src_h, transcode_cfg.get("profiles"))
            cmaf_dir = work / "cmaf"
            for r in ladder:
                (cmaf_dir / f"v_{r['name']}").mkdir(parents=True, exist_ok=True)
            run_cmd(build_transcode_args(src, cmaf_dir, ladder, has_audio, gop, seg_secs), cancel_ev)

            master_lines = ["#EXTM3U", "#EXT-X-VERSION:7", "#EXT-X-INDEPENDENT-SEGMENTS"]
            renditions: list[dict[str, Any]] = []
            for r in ladder:
                rung_dir = cmaf_dir / f"v_{r['name']}"
                rung_bytes = sum(p.stat().st_size for p in rung_dir.rglob("*") if p.is_file())
                codecs = "avc1.640028,mp4a.40.2" if (has_audio and r["height"] >= 1080) else (
                    "avc1.64001f,mp4a.40.2" if has_audio else (
                        "avc1.640028" if r["height"] >= 1080 else "avc1.64001f"
                    )
                )
                bw = (r["maxrate_kbps"] + (r["audio_kbps"] if has_audio else 0)) * 1000
                master_lines.append(
                    f'#EXT-X-STREAM-INF:BANDWIDTH={bw},RESOLUTION={r["width"]}x{r["height"]},CODECS="{codecs}"'
                )
                master_lines.append(f"v_{r['name']}/prog.m3u8")
                renditions.append({
                    "id": f"ren_{video_id}_{r['name']}",
                    "video_id": video_id,
                    "profile_name": r["name"],
                    "codec": "h264",
                    "audio_codec": "aac" if has_audio else None,
                    "width": r["width"],
                    "height": r["height"],
                    "bitrate_kbps": r["maxrate_kbps"],
                    "audio_kbps": r["audio_kbps"] if has_audio else None,
                    "playlist_key": f"videos/{video_id}/cmaf/v_{r['name']}/prog.m3u8",
                    "size_bytes": rung_bytes,
                    "created_at": datetime.now(timezone.utc).isoformat(),
                })
            (cmaf_dir / "master.m3u8").write_text("\n".join(master_lines) + "\n", encoding="utf-8")
            poster = work / "poster.jpg"
            run_cmd(["ffmpeg", "-y", "-hide_banner", "-loglevel", "error", "-i", str(src), "-frames:v", "1", "-q:v", "4", str(poster)], cancel_ev, timeout=30.0)
            timings["transcode"] = int((time.monotonic() - t2) * 1000)

            t3 = time.monotonic()
            items = [(f"videos/{video_id}/cmaf/{validate_rel_path(p.relative_to(cmaf_dir).as_posix())}", p) for p in sorted(cmaf_dir.rglob("*")) if p.is_file()]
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
                    put_url = resolve_url(base, str(target["put_url"]))
                    hdrs = build_upload_headers(base, put_url, target.get("headers"), job_token)
                    http_put_file(put_url, local_file, headers=hdrs, timeout=120.0)
                else:
                    rel_under_video = validate_rel_path(key[len(f"videos/{video_id}/"):])
                    upload_url = f"{base}/v1/internal/workers/jobs/{job_id}/object/{rel_under_video}"
                    http_put_file(
                        upload_url,
                        local_file,
                        headers=build_upload_headers(base, upload_url, None, job_token),
                        timeout=120.0,
                    )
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
                "renditions": renditions,
            }
            http_json(complete_url, method="POST", payload=report, token=job_token)
            print(f"[worker] completed job={job_id} video={video_id} attempt={attempt} files={len(items)} rungs={len(renditions)}")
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
                    payload={
                        "error": str(exc),
                        "retryable": is_retryable_job_error(exc),
                        "worker_id": worker_id,
                        "attempt": attempt,
                    },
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

    # Verify the 7 hardened worker behaviors:
    tree = ast.parse(Path(__file__).read_text(encoding="utf-8"))
    read_bytes_calls = [
        node for node in ast.walk(tree)
        if isinstance(node, ast.Attribute) and node.attr == "read_bytes"
    ]
    assert not read_bytes_calls, "worker.py must stream uploads instead of calling read_bytes()"
    worker_mode_values = [
        v.value for n in ast.walk(tree) if isinstance(n, ast.Dict)
        for k, v in zip(n.keys, n.values)
        if isinstance(k, ast.Constant) and k.value == "worker_mode" and isinstance(v, ast.Constant)
    ]
    assert worker_mode_values and all(v == "worker" for v in worker_mode_values), (
        f"worker_mode must be 'worker' everywhere, found {worker_mode_values}"
    )

    assert "PermanentJobError" in globals(), "PermanentJobError must be defined for non-retryable failures"
    assert not is_retryable_job_error(PermanentJobError("encrypted")), "PermanentJobError must set retryable=False"
    assert is_retryable_job_error(RuntimeError("transient network")), "transient RuntimeError must remain retryable=True"

    hdrs_rel = build_upload_headers("https://api.example.com", "https://api.example.com/v1/internal/workers/jobs/j1/object/x", [], "jobtok")
    assert hdrs_rel.get("Authorization") == "Bearer jobtok", "same-origin put_url without token= must inject Bearer token"
    hdrs_sig = build_upload_headers("https://api.example.com", "https://s3.amazonaws.com/bucket/k?X-Amz-Signature=abc", {}, "jobtok")
    assert "Authorization" not in hdrs_sig, "cross-origin presigned put_url must not leak Bearer token"

    assert compute_gop_frames(29.97, 4) == 120, "GOP must match probed FPS * segment duration"
    assert compute_gop_frames(24.0, 2) == 48

    ladder = plan_abr_ladder(
        1920,
        1080,
        [
            {"name": "360p", "max_width": 640, "max_height": 360, "maxrate_kbps": 800, "bufsize_kbps": 1600, "audio_kbps": 128, "crf": 24},
            {"name": "720p", "max_width": 1280, "max_height": 720, "maxrate_kbps": 2800, "bufsize_kbps": 5600, "audio_kbps": 128, "crf": 22},
            {"name": "2160p", "max_width": 3840, "max_height": 2160, "maxrate_kbps": 18000, "bufsize_kbps": 36000, "audio_kbps": 192, "crf": 19},
        ],
    )
    assert [r["name"] for r in ladder] == ["360p", "720p"], f"expected [360p, 720p] without upscaling 2160p, got {ladder}"
    cmd = build_transcode_args(Path("/tmp/in.mp4"), Path("/tmp/cmaf"), ladder, has_audio=True, gop=120, seg_secs=4)
    assert "-g" in cmd and cmd[cmd.index("-g") + 1] == "120" and "split=2" in " ".join(cmd), f"unexpected multi-rung cmd: {cmd}"

    # Verify parse_ffprobe_fps handles NTSC fractions cleanly.
    assert abs(parse_ffprobe_fps({"avg_frame_rate": "30000/1001"}) - 29.97) < 0.01

    # Verify streaming PUT sends exact bytes and Content-Length without loading whole file.
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    received: dict[str, Any] = {}

    class _PutHandler(BaseHTTPRequestHandler):
        def do_PUT(self) -> None:
            length = int(self.headers.get("Content-Length") or 0)
            received["auth"] = self.headers.get("Authorization")
            received["body"] = self.rfile.read(length)
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"ok")

        def log_message(self, format: str, *args: Any) -> None:
            return

    server = ThreadingHTTPServer(("127.0.0.1", 0), _PutHandler)
    port = server.server_address[1]
    t = threading.Thread(target=server.serve_forever, daemon=True)
    t.start()
    try:
        with tempfile.TemporaryDirectory(prefix="pyworker-selftest-") as td:
            fp = Path(td) / "chunk.bin"
            payload_bytes = b"0123456789abcdef" * 16384  # 256 KiB (> 64 KiB read block)
            fp.write_bytes(payload_bytes)
            target_url = f"http://127.0.0.1:{port}/v1/internal/workers/jobs/j1/object/seg.m4s"
            hdrs = build_upload_headers(f"http://127.0.0.1:{port}", target_url, None, "jobtok")
            st, _ = http_put_file(target_url, fp, headers=hdrs, timeout=10.0)
            assert st == 200 and received["auth"] == "Bearer jobtok" and received["body"] == payload_bytes
    finally:
        server.shutdown()
        server.server_close()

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
            "worker_mode": "worker",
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
