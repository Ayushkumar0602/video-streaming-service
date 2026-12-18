#!/usr/bin/env python3
"""Reproducible transcode & CMAF packaging benchmark harness (FIX-10).

Supports three modes:
  * local   : Runs synthetic or local-file ffmpeg transcode + CMAF packaging
              (single-pass or split -> parallel chunk -> zero-faststart concat).
  * api     : Uploads a video to a running control-plane URL and records
              end-to-end timing + any server-reported stage timings.
  * dry-run : Emits a schema-valid sample report with real host hardware info
              without invoking encoders or network requests.

Standard-library only. Never uses shell=True.
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
import http.client
import json
import math
import os
from pathlib import Path
import platform
import resource
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from typing import Any
import urllib.error
import urllib.parse
import urllib.request

DIRECT_CMAF_MOVFLAGS = "frag_keyframe+empty_moov+default_base_moof"
UPLOAD_CHUNK_BYTES = 65_536

RUNG_PRESETS: dict[str, tuple[int, int, int]] = {
    "2160p": (3840, 2160, 14000),
    "1440p": (2560, 1440, 8500),
    "1080p": (1920, 1080, 5000),
    "720p": (1280, 720, 2800),
    "480p": (854, 480, 1400),
    "360p": (640, 360, 800),
}

ENCODER_TO_FFMPEG: dict[str, str] = {
    "cpu": "libx264",
    "libx264": "libx264",
    "nvenc": "h264_nvenc",
    "qsv": "h264_qsv",
    "vaapi": "h264_vaapi",
    "videotoolbox": "h264_videotoolbox",
}


@dataclass(frozen=True)
class RungSpec:
    name: str
    width: int
    height: int
    bitrate_kbps: int


@dataclass(frozen=True)
class HardwareInfo:
    os: str
    arch: str
    cpu_model: str
    cpu_cores: int
    ram_gib: float
    gpu: str


@dataclass
class BenchmarkResult:
    timestamp_utc: str
    git_sha: str
    mode: str
    encoder: str
    preset: str
    hardware: HardwareInfo
    rungs: list[str]
    max_fps: int | None
    distributed_chunking: bool
    packager: str
    duration_secs: float
    download_ms: float
    upload_ms: float
    upload_download_ms: float
    encode_ms: float
    package_ms: float
    total_ms: float
    peak_rss_mb: float
    staging_disk_gib: float
    aggregate_rss_mb: float | None = None
    stage_timings_ms: dict[str, float] = field(default_factory=dict)
    notes: str | None = None


def _run_cmd(cmd: list[str], cwd: Path | None = None) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        cmd,
        cwd=str(cwd) if cwd is not None else None,
        shell=False,
        check=True,
        text=True,
        capture_output=True,
    )


def _run_cmd_quiet(cmd: list[str]) -> str | None:
    try:
        proc = subprocess.run(
            cmd,
            shell=False,
            check=True,
            text=True,
            capture_output=True,
            timeout=5.0,
        )
        out = proc.stdout.strip()
        return out or None
    except (OSError, subprocess.SubprocessError):
        return None


def detect_git_sha(repo_root: Path) -> str:
    out = _run_cmd_quiet(["git", "-C", str(repo_root), "rev-parse", "--short", "HEAD"])
    return out or "unknown"


def detect_hardware() -> HardwareInfo:
    system = platform.system()
    arch = platform.machine() or "unknown"
    cpu_cores = os.cpu_count() or 1
    cpu_model = platform.processor() or "unknown"
    ram_gib = 0.0
    gpu = "none"

    if system == "Darwin":
        brand = _run_cmd_quiet(["sysctl", "-n", "machdep.cpu.brand_string"])
        if brand:
            cpu_model = brand
        mem_raw = _run_cmd_quiet(["sysctl", "-n", "hw.memsize"])
        if mem_raw and mem_raw.isdigit():
            ram_gib = round(int(mem_raw) / (1024**3), 2)
        arm64 = _run_cmd_quiet(["sysctl", "-n", "hw.optional.arm64"])
        if arm64 == "1":
            gpu = "Apple Silicon / VideoToolbox"
        elif shutil.which("ffmpeg"):
            encs = _run_cmd_quiet(["ffmpeg", "-hide_banner", "-encoders"]) or ""
            if "h264_videotoolbox" in encs:
                gpu = "VideoToolbox"
    elif system == "Linux":
        cpuinfo = Path("/proc/cpuinfo")
        if cpuinfo.is_file():
            for line in cpuinfo.read_text(encoding="utf-8", errors="replace").splitlines():
                if line.lower().startswith("model name") and ":" in line:
                    cpu_model = line.split(":", 1)[1].strip()
                    break
        meminfo = Path("/proc/meminfo")
        if meminfo.is_file():
            for line in meminfo.read_text(encoding="utf-8", errors="replace").splitlines():
                if line.startswith("MemTotal:"):
                    parts = line.split()
                    if len(parts) >= 2 and parts[1].isdigit():
                        ram_gib = round((int(parts[1]) * 1024) / (1024**3), 2)
                    break
        if shutil.which("nvidia-smi"):
            nv = _run_cmd_quiet(
                ["nvidia-smi", "--query-gpu=name", "--format=csv,noheader"]
            )
            if nv:
                gpu = nv.splitlines()[0].strip()
        elif Path("/dev/dri/renderD128").exists():
            gpu = "VAAPI/QSV (/dev/dri/renderD128)"

    return HardwareInfo(
        os=system,
        arch=arch,
        cpu_model=cpu_model,
        cpu_cores=cpu_cores,
        ram_gib=ram_gib,
        gpu=gpu,
    )


def ru_maxrss_to_mb(ru_maxrss: int, platform_name: str | None = None) -> float:
    plat = platform_name if platform_name is not None else sys.platform
    if plat == "darwin":
        return round(ru_maxrss / (1024 * 1024), 2)
    return round(ru_maxrss / 1024.0, 2)


def measure_children_peak_rss_mb() -> float:
    usage = resource.getrusage(resource.RUSAGE_CHILDREN)
    return ru_maxrss_to_mb(usage.ru_maxrss)


def _parse_ps_rss_rows(text: str) -> list[tuple[int, int, int]]:
    """Parses `ps -eo pid=,ppid=,rss=` output into `(pid, ppid, rss_kib)` tuples."""
    rows: list[tuple[int, int, int]] = []
    for line in text.splitlines():
        parts = line.split()
        if len(parts) < 3:
            continue
        try:
            rows.append((int(parts[0]), int(parts[1]), int(parts[2])))
        except ValueError:
            continue
    return rows


def _read_proc_rss_rows() -> list[tuple[int, int, int]]:
    """Reads `(pid, ppid, rss_kib)` rows from Linux `/proc` without spawning subprocesses."""
    proc_root = Path("/proc")
    rows: list[tuple[int, int, int]] = []
    for entry in proc_root.iterdir():
        if not entry.name.isdigit():
            continue
        pid = int(entry.name)
        try:
            stat_text = (entry / "stat").read_text(encoding="utf-8", errors="replace")
            rparen = stat_text.rfind(")")
            if rparen == -1:
                continue
            rest = stat_text[rparen + 2 :].split()
            ppid = int(rest[1])
            rss_kib = 0
            for line in (entry / "status").read_text(encoding="utf-8", errors="replace").splitlines():
                if line.startswith("VmRSS:"):
                    rss_kib = int(line.split()[1])
                    break
            rows.append((pid, ppid, rss_kib))
        except (OSError, ValueError, IndexError):
            continue
    return rows


def sum_descendant_rss_mb(root_pid: int, proc_rows: list[tuple[int, int, int]]) -> float:
    """Sums concurrent resident RSS (in MiB) across all live descendants of `root_pid`."""
    children_by_ppid: dict[int, list[int]] = {}
    rss_by_pid: dict[int, int] = {}
    for pid, ppid, rss_kib in proc_rows:
        rss_by_pid[pid] = max(0, rss_kib)
        if pid != ppid:
            children_by_ppid.setdefault(ppid, []).append(pid)

    total_kib = 0
    seen = {root_pid}
    stack = list(children_by_ppid.get(root_pid, ()))
    while stack:
        pid = stack.pop()
        if pid in seen:
            continue
        seen.add(pid)
        total_kib += rss_by_pid.get(pid, 0)
        stack.extend(children_by_ppid.get(pid, ()))
    return round(total_kib / 1024.0, 2)


def sample_descendant_rss_mb(root_pid: int | None = None) -> float | None:
    """Samples total live RSS (in MiB) of all descendant processes of `root_pid`."""
    pid = os.getpid() if root_pid is None else root_pid
    if Path("/proc").is_dir():
        try:
            return sum_descendant_rss_mb(pid, _read_proc_rss_rows())
        except OSError:
            return None
    try:
        proc = subprocess.run(
            ["ps", "-eo", "pid=,ppid=,rss="],
            shell=False,
            check=True,
            text=True,
            capture_output=True,
            timeout=2.0,
        )
        return sum_descendant_rss_mb(pid, _parse_ps_rss_rows(proc.stdout))
    except (OSError, subprocess.SubprocessError):
        return None


class DescendantRssSampler:
    """Background sampler capturing peak aggregate RSS across concurrent child processes."""

    def __init__(self, interval_secs: float = 0.1) -> None:
        self._interval_secs = interval_secs
        self._stop = threading.Event()
        self._lock = threading.Lock()
        self._peak_mb: float | None = None
        self._thread: threading.Thread | None = None

    def _record_once(self) -> None:
        sample = sample_descendant_rss_mb()
        if sample is None:
            return
        with self._lock:
            self._peak_mb = sample if self._peak_mb is None else max(self._peak_mb, sample)

    def _loop(self) -> None:
        while not self._stop.wait(self._interval_secs):
            self._record_once()

    @property
    def peak_mb(self) -> float | None:
        with self._lock:
            return self._peak_mb

    def __enter__(self) -> DescendantRssSampler:
        self._record_once()
        self._thread = threading.Thread(target=self._loop, daemon=True)
        self._thread.start()
        return self

    def __exit__(self, *_exc: object) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=2.0)
        self._record_once()


def directory_size_bytes(path: Path) -> int:
    total = 0
    if not path.exists():
        return 0
    for root, _, files in os.walk(path):
        for fname in files:
            fpath = Path(root) / fname
            try:
                total += fpath.stat().st_size
            except OSError:
                continue
    return total


def bytes_to_gib(num_bytes: int) -> float:
    return round(num_bytes / (1024**3), 6)


def parse_rungs(raw: str) -> list[RungSpec]:
    items = [item.strip() for item in raw.split(",") if item.strip()]
    if not items:
        raise ValueError("at least one rung must be specified")
    specs: list[RungSpec] = []
    seen: set[str] = set()
    for item in items:
        key = item.lower()
        if key in RUNG_PRESETS:
            w, h, kbps = RUNG_PRESETS[key]
            name = key
        elif "@" in item and "x" in item.split("@", 1)[0]:
            dims, kbps_raw = item.split("@", 1)
            w_s, h_s = dims.lower().split("x", 1)
            w, h, kbps = int(w_s), int(h_s), int(kbps_raw)
            if w <= 0 or h <= 0 or kbps <= 0:
                raise ValueError(f"invalid custom rung '{item}'")
            name = f"{h}p"
        else:
            raise ValueError(
                f"unknown rung '{item}' (expected one of {', '.join(RUNG_PRESETS)} or WxH@kbps)"
            )
        if name in seen:
            raise ValueError(f"duplicate rung '{name}'")
        seen.add(name)
        specs.append(RungSpec(name=name, width=w, height=h, bitrate_kbps=kbps))
    return specs


def parse_resolution(raw: str) -> tuple[int, int]:
    parts = raw.lower().split("x", 1)
    if len(parts) != 2:
        raise ValueError(f"invalid resolution '{raw}' (expected WxH)")
    w, h = int(parts[0]), int(parts[1])
    if w <= 0 or h <= 0:
        raise ValueError(f"resolution must be positive: '{raw}'")
    return w, h


def resolve_ffmpeg_encoder(requested: str) -> tuple[str, str]:
    key = requested.lower()
    if key == "auto":
        encs = _run_cmd_quiet(["ffmpeg", "-hide_banner", "-encoders"]) or ""
        for label, codec in [
            ("nvenc", "h264_nvenc"),
            ("qsv", "h264_qsv"),
            ("vaapi", "h264_vaapi"),
            ("videotoolbox", "h264_videotoolbox"),
        ]:
            if codec in encs:
                return label, codec
        return "cpu", "libx264"
    if key not in ENCODER_TO_FFMPEG:
        raise ValueError(f"unsupported encoder '{requested}'")
    return key, ENCODER_TO_FFMPEG[key]


def probe_media(input_path: Path) -> tuple[float, int, int, float]:
    out = _run_cmd(
        [
            "ffprobe",
            "-v",
            "error",
            "-select_streams",
            "v:0",
            "-show_entries",
            "format=duration:stream=width,height,r_frame_rate",
            "-of",
            "json",
            str(input_path),
        ]
    ).stdout
    data = json.loads(out)
    fmt_dur = float(data.get("format", {}).get("duration", 0.0) or 0.0)
    streams = data.get("streams") or [{}]
    stream = streams[0]
    w = int(stream.get("width", 1280))
    h = int(stream.get("height", 720))
    fps_raw = str(stream.get("r_frame_rate", "30/1"))
    if "/" in fps_raw:
        num, den = fps_raw.split("/", 1)
        fps = float(num) / max(float(den), 1.0)
    else:
        fps = float(fps_raw)
    if not math.isfinite(fps) or fps <= 0:
        fps = 30.0
    return fmt_dur, w, h, fps


def generate_synthetic_input(
    dest: Path, duration_secs: float, width: int, height: int, fps: int
) -> None:
    gop = max(fps * 2, 1)
    _run_cmd(
        [
            "ffmpeg",
            "-hide_banner",
            "-y",
            "-f",
            "lavfi",
            "-i",
            f"testsrc2=duration={duration_secs:.3f}:size={width}x{height}:rate={fps}",
            "-f",
            "lavfi",
            "-i",
            f"sine=frequency=440:duration={duration_secs:.3f}",
            "-c:v",
            "libx264",
            "-preset",
            "ultrafast",
            "-g",
            str(gop),
            "-keyint_min",
            str(gop),
            "-sc_threshold",
            "0",
            "-pix_fmt",
            "yuv420p",
            "-c:a",
            "aac",
            "-b:a",
            "128k",
            "-shortest",
            str(dest),
        ]
    )


def _encoder_rate_args(ffmpeg_codec: str, bitrate_kbps: int, preset: str) -> list[str]:
    buf = bitrate_kbps * 2
    if ffmpeg_codec == "libx264":
        return [
            "-c:v",
            "libx264",
            "-preset",
            preset,
            "-crf",
            "23",
            "-maxrate",
            f"{bitrate_kbps}k",
            "-bufsize",
            f"{buf}k",
        ]
    if ffmpeg_codec == "h264_nvenc":
        return [
            "-c:v",
            "h264_nvenc",
            "-preset",
            "p2",
            "-b:v",
            f"{bitrate_kbps}k",
            "-maxrate",
            f"{bitrate_kbps}k",
            "-bufsize",
            f"{buf}k",
        ]
    return [
        "-c:v",
        ffmpeg_codec,
        "-b:v",
        f"{bitrate_kbps}k",
        "-maxrate",
        f"{bitrate_kbps}k",
        "-bufsize",
        f"{buf}k",
    ]


def _build_ladder_cmd(
    input_path: Path,
    out_dir: Path,
    rungs: list[RungSpec],
    ffmpeg_codec: str,
    preset: str,
    target_fps: int,
    segment_secs: int,
    include_audio: bool,
    faststart: bool,
    threads: int = 0,
) -> list[str]:
    gop = max(target_fps * 2, 1)
    cmd = ["ffmpeg", "-hide_banner", "-y", "-nostats"]
    if threads > 0:
        cmd.extend(["-threads", str(threads)])
    cmd.extend(["-i", str(input_path)])
    if not include_audio:
        cmd.append("-an")

    if len(rungs) == 1:
        r0 = rungs[0]
        filter_complex = (
            f"[0:v]setpts=PTS-STARTPTS,fps={target_fps},format=yuv420p,"
            f"scale={r0.width}:{r0.height}:flags=lanczos[v0]"
        )
    else:
        split_labels = "".join(f"[v{i}_in]" for i in range(len(rungs)))
        filter_parts = [
            f"[0:v]setpts=PTS-STARTPTS,fps={target_fps},format=yuv420p,split={len(rungs)}{split_labels}"
        ]
        for i, rung in enumerate(rungs):
            filter_parts.append(f"[v{i}_in]scale={rung.width}:{rung.height}:flags=lanczos[v{i}]")
        filter_complex = ";".join(filter_parts)
    cmd.extend(["-filter_complex", filter_complex])

    for i, rung in enumerate(rungs):
        cmd.extend(["-map", f"[v{i}]"])
        cmd.extend(_encoder_rate_args(ffmpeg_codec, rung.bitrate_kbps, preset))
        cmd.extend(
            [
                "-fps_mode",
                "cfr",
                "-r",
                str(target_fps),
                "-g",
                str(gop),
                "-keyint_min",
                str(gop),
                "-sc_threshold",
                "0",
                "-flags",
                "+cgop",
                "-pix_fmt",
                "yuv420p",
                "-avoid_negative_ts",
                "make_zero",
            ]
        )
        if faststart:
            cmd.extend(["-movflags", "+faststart"])
        elif include_audio:
            cmd.extend(["-movflags", DIRECT_CMAF_MOVFLAGS])
        cmd.append(str(out_dir / f"video_{rung.name}.mp4"))

    if include_audio:
        audio_cmd = [
            "-map",
            "0:a:0",
            "-c:a",
            "aac",
            "-b:a",
            "128k",
            "-ac",
            "2",
            "-ar",
            "48000",
            "-avoid_negative_ts",
            "make_zero",
        ]
        if not faststart:
            audio_cmd.extend(["-movflags", DIRECT_CMAF_MOVFLAGS])
        audio_cmd.append(str(out_dir / "audio.m4a"))
        cmd.extend(audio_cmd)
    return cmd


def _package_cmaf(
    encoded_dir: Path,
    cmaf_dir: Path,
    rungs: list[RungSpec],
    packager_choice: str,
    segment_secs: int,
) -> str:
    cmaf_dir.mkdir(parents=True, exist_ok=True)
    audio_path = encoded_dir / "audio.m4a"
    has_audio = audio_path.is_file()

    use_shaka = False
    if packager_choice == "shaka":
        if not shutil.which("packager"):
            raise RuntimeError("--packager shaka requested, but 'packager' binary was not found")
        use_shaka = True
    elif packager_choice == "auto" and shutil.which("packager"):
        use_shaka = True

    if use_shaka:
        cmd = ["packager"]
        for rung in rungs:
            v_dir = cmaf_dir / f"v_{rung.name}"
            v_dir.mkdir(parents=True, exist_ok=True)
            cmd.append(
                f"in={encoded_dir / f'video_{rung.name}.mp4'},stream=video,"
                f"init_segment={v_dir / 'init.mp4'},"
                f"segment_template={v_dir / 'seg_$Number%05d$.m4s'},"
                f"playlist_name=v_{rung.name}/playlist.m3u8"
            )
        if has_audio:
            a_dir = cmaf_dir / "a_default"
            a_dir.mkdir(parents=True, exist_ok=True)
            cmd.append(
                f"in={audio_path},stream=audio,"
                f"init_segment={a_dir / 'init.mp4'},"
                f"segment_template={a_dir / 'seg_$Number%05d$.m4s'},"
                f"playlist_name=a_default/playlist.m3u8,hls_group_id=audio,hls_name=Default"
            )
        cmd.extend(
            [
                "--segment_duration",
                str(segment_secs),
                "--fragment_duration",
                str(segment_secs),
                "--hls_master_playlist_output",
                str(cmaf_dir / "master.m3u8"),
                "--mpd_output",
                str(cmaf_dir / "manifest.mpd"),
                "--hls_playlist_type",
                "VOD",
            ]
        )
        _run_cmd(cmd)
        return "shaka"

    def _pkg_rung(rung: RungSpec) -> None:
        v_dir = cmaf_dir / f"v_{rung.name}"
        v_dir.mkdir(parents=True, exist_ok=True)
        cmd = [
            "ffmpeg",
            "-hide_banner",
            "-y",
            "-nostats",
            "-i",
            str(encoded_dir / f"video_{rung.name}.mp4"),
        ]
        if has_audio:
            cmd.extend(["-i", str(audio_path), "-map", "0:v:0", "-map", "1:a:0"])
        else:
            cmd.extend(["-map", "0:v:0"])
        cmd.extend(["-c", "copy"])
        if has_audio:
            cmd.append("-shortest")
        cmd.extend(
            [
                "-f",
                "hls",
                "-hls_time",
                str(segment_secs),
                "-hls_segment_type",
                "fmp4",
                "-hls_playlist_type",
                "vod",
                "-hls_flags",
                "independent_segments",
                "-hls_fmp4_init_filename",
                "init.mp4",
                "-hls_segment_filename",
                str(v_dir / "seg_%05d.m4s"),
                str(v_dir / "playlist.m3u8"),
            ]
        )
        _run_cmd(cmd)

    workers = min(len(rungs), 4)
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futs = [pool.submit(_pkg_rung, r) for r in rungs]
        for fut in as_completed(futs):
            fut.result()

    master_lines = ["#EXTM3U", "#EXT-X-VERSION:7", "#EXT-X-INDEPENDENT-SEGMENTS"]
    for rung in rungs:
        bw = (rung.bitrate_kbps + (128 if has_audio else 0)) * 1000
        codecs = "avc1.64001f,mp4a.40.2" if has_audio else "avc1.64001f"
        master_lines.append(
            f'#EXT-X-STREAM-INF:BANDWIDTH={bw},RESOLUTION={rung.width}x{rung.height},CODECS="{codecs}"'
        )
        master_lines.append(f"v_{rung.name}/playlist.m3u8")
    (cmaf_dir / "master.m3u8").write_text("\n".join(master_lines) + "\n", encoding="utf-8")
    return "ffmpeg"


def run_local_benchmark(args: argparse.Namespace, repo_root: Path, staging: Path) -> BenchmarkResult:
    if not shutil.which("ffmpeg") or not shutil.which("ffprobe"):
        raise RuntimeError("local mode requires 'ffmpeg' and 'ffprobe' on PATH")

    rungs = parse_rungs(args.rungs)
    encoder_label, ffmpeg_codec = resolve_ffmpeg_encoder(args.encoder)
    hw = detect_hardware()

    if args.generate_input:
        w, h = parse_resolution(args.resolution)
        input_path = staging / "synthetic_input.mp4"
        generate_synthetic_input(input_path, args.duration_secs, w, h, args.source_fps)
    else:
        if not args.input:
            raise ValueError("either --input or --generate-input is required in local mode")
        input_path = Path(args.input).resolve()
        if not input_path.is_file():
            raise FileNotFoundError(f"input file does not exist: {input_path}")

    duration_secs, _, _, src_fps = probe_media(input_path)
    target_fps = int(round(src_fps))
    if args.max_fps is not None and args.max_fps > 0:
        target_fps = min(target_fps, args.max_fps)

    encoded_dir = staging / "encoded"
    encoded_dir.mkdir(parents=True, exist_ok=True)
    cmaf_dir = staging / "cmaf"
    stage_timings: dict[str, float] = {}
    peak_disk_bytes = 0

    t_total_start = time.perf_counter()
    t_encode_start = time.perf_counter()

    with DescendantRssSampler() as rss_sampler:
        if args.distributed_chunking and args.chunk_secs > 0:
            chunks_dir = staging / "chunks"
            src_chunks_dir = chunks_dir / "src"
            src_chunks_dir.mkdir(parents=True, exist_ok=True)

            t_split = time.perf_counter()
            _run_cmd(
                [
                    "ffmpeg",
                    "-hide_banner",
                    "-y",
                    "-nostats",
                    "-i",
                    str(input_path),
                    "-map",
                    "0:v:0",
                    "-an",
                    "-c:v",
                    "copy",
                    "-f",
                    "segment",
                    "-segment_time",
                    str(args.chunk_secs),
                    "-reset_timestamps",
                    "1",
                    str(src_chunks_dir / "chunk_%04d.mkv"),
                ]
            )
            _run_cmd(
                [
                    "ffmpeg",
                    "-hide_banner",
                    "-y",
                    "-nostats",
                    "-i",
                    str(input_path),
                    "-vn",
                    "-map",
                    "0:a:0",
                    "-af",
                    "aresample=async=1:first_pts=0",
                    "-c:a",
                    "aac",
                    "-b:a",
                    "128k",
                    "-ac",
                    "2",
                    "-ar",
                    "48000",
                    "-avoid_negative_ts",
                    "make_zero",
                    "-movflags",
                    DIRECT_CMAF_MOVFLAGS,
                    str(encoded_dir / "audio.m4a"),
                ]
            )
            stage_timings["split_and_audio_ms"] = round((time.perf_counter() - t_split) * 1000.0, 2)

            chunk_files = sorted(src_chunks_dir.glob("chunk_*.mkv"))
            if not chunk_files:
                raise RuntimeError("GOP split produced 0 chunks")

            t_chunks = time.perf_counter()
            max_parallel = max(1, args.parallel_chunks)
            per_chunk_threads = max(1, hw.cpu_cores // max_parallel)

            def _transcode_chunk(idx_and_path: tuple[int, Path]) -> None:
                idx, cpath = idx_and_path
                cout = chunks_dir / f"out_{idx:04d}"
                cout.mkdir(parents=True, exist_ok=True)
                cmd = _build_ladder_cmd(
                    cpath,
                    cout,
                    rungs,
                    ffmpeg_codec,
                    args.preset,
                    target_fps,
                    args.segment_secs,
                    include_audio=False,
                    faststart=False,
                    threads=per_chunk_threads,
                )
                _run_cmd(cmd)

            with ThreadPoolExecutor(max_workers=max_parallel) as pool:
                futs = [pool.submit(_transcode_chunk, item) for item in enumerate(chunk_files)]
                for fut in as_completed(futs):
                    fut.result()
            stage_timings["chunk_encode_ms"] = round((time.perf_counter() - t_chunks) * 1000.0, 2)

            t_concat = time.perf_counter()

            def _concat_rung(rung: RungSpec) -> None:
                list_file = chunks_dir / f"concat_{rung.name}.txt"
                lines = [
                    f"file 'out_{idx:04d}/video_{rung.name}.mp4'\n"
                    for idx in range(len(chunk_files))
                ]
                list_file.write_text("".join(lines), encoding="utf-8")
                # Direct single-pass fMP4 concat (moov before mdat) before CMAF packaging.
                _run_cmd(
                    [
                        "ffmpeg",
                        "-hide_banner",
                        "-y",
                        "-nostats",
                        "-f",
                        "concat",
                        "-safe",
                        "0",
                        "-i",
                        str(list_file),
                        "-c",
                        "copy",
                        "-movflags",
                        DIRECT_CMAF_MOVFLAGS,
                        str(encoded_dir / f"video_{rung.name}.mp4"),
                    ]
                )

            with ThreadPoolExecutor(max_workers=min(len(rungs), 4)) as pool:
                futs = [pool.submit(_concat_rung, r) for r in rungs]
                for fut in as_completed(futs):
                    fut.result()
            stage_timings["stitch_concat_ms"] = round((time.perf_counter() - t_concat) * 1000.0, 2)
            peak_disk_bytes = max(peak_disk_bytes, directory_size_bytes(staging))
        else:
            cmd = _build_ladder_cmd(
                input_path,
                encoded_dir,
                rungs,
                ffmpeg_codec,
                args.preset,
                target_fps,
                args.segment_secs,
                include_audio=True,
                faststart=False,
            )
            _run_cmd(cmd)
            peak_disk_bytes = max(peak_disk_bytes, directory_size_bytes(staging))

        encode_ms = round((time.perf_counter() - t_encode_start) * 1000.0, 2)

        t_pkg_start = time.perf_counter()
        used_packager = _package_cmaf(
            encoded_dir, cmaf_dir, rungs, args.packager, args.segment_secs
        )
        package_ms = round((time.perf_counter() - t_pkg_start) * 1000.0, 2)
        stage_timings["package_ms"] = package_ms

        # Verify packaged master.m3u8 with ffprobe (and manifest.mpd when Shaka is used).
        _run_cmd(
            [
                "ffprobe",
                "-v",
                "error",
                "-show_entries",
                "stream=codec_name",
                "-of",
                "json",
                str(cmaf_dir / "master.m3u8"),
            ]
        )
        if used_packager == "shaka":
            mpd_path = cmaf_dir / "manifest.mpd"
            if not mpd_path.is_file() or mpd_path.stat().st_size == 0:
                raise RuntimeError(f"Shaka packager did not produce non-empty {mpd_path}")

    peak_disk_bytes = max(peak_disk_bytes, directory_size_bytes(staging))
    total_ms = round((time.perf_counter() - t_total_start) * 1000.0, 2)

    return BenchmarkResult(
        timestamp_utc=datetime.now(timezone.utc).isoformat(),
        git_sha=detect_git_sha(repo_root),
        mode="local",
        encoder=encoder_label,
        preset=args.preset,
        hardware=hw,
        rungs=[r.name for r in rungs],
        max_fps=args.max_fps,
        distributed_chunking=bool(args.distributed_chunking),
        packager=used_packager,
        duration_secs=round(duration_secs, 3),
        download_ms=0.0,
        upload_ms=0.0,
        upload_download_ms=0.0,
        encode_ms=encode_ms,
        package_ms=package_ms,
        total_ms=total_ms,
        peak_rss_mb=measure_children_peak_rss_mb(),
        aggregate_rss_mb=rss_sampler.peak_mb,
        staging_disk_gib=bytes_to_gib(peak_disk_bytes),
        stage_timings_ms=stage_timings,
        notes=(
            "peak_rss_mb reports RUSAGE_CHILDREN.ru_maxrss (peak single-child lifetime RSS); "
            "aggregate_rss_mb samples concurrent descendant RSS across parallel processes"
        ),
    )


def _http_json(
    url: str,
    method: str = "GET",
    payload: dict[str, Any] | None = None,
    token: str | None = None,
    timeout: float = 30.0,
) -> dict[str, Any]:
    headers: dict[str, str] = {"Accept": "application/json"}
    data: bytes | None = None
    if payload is not None:
        headers["Content-Type"] = "application/json"
        data = json.dumps(payload).encode("utf-8")
    if token:
        headers["Authorization"] = f"Bearer {token}"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        raw = resp.read().decode("utf-8")
        return json.loads(raw) if raw else {}


def parse_presigned_headers(raw_headers: Any) -> list[tuple[str, str]]:
    if raw_headers is None:
        return []
    if isinstance(raw_headers, dict):
        return [(str(k), str(v)) for k, v in raw_headers.items()]
    if isinstance(raw_headers, (list, tuple)):
        pairs: list[tuple[str, str]] = []
        for item in raw_headers:
            if not isinstance(item, (list, tuple)) or len(item) != 2:
                raise ValueError(f"invalid presigned header pair: {item!r}")
            pairs.append((str(item[0]), str(item[1])))
        return pairs
    raise ValueError(f"unsupported presigned headers container: {type(raw_headers).__name__}")


def resolve_api_url(base_url: str, target_url: str) -> str:
    raw = target_url.strip()
    if raw.startswith("//"):
        raise ValueError(f"protocol-relative URL is not allowed: '{target_url}'")
    resolved = urllib.parse.urljoin(f"{base_url.rstrip('/')}/", raw)
    parsed = urllib.parse.urlsplit(resolved)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise ValueError(f"resolved URL must be http(s), got '{resolved}'")
    return resolved


def build_upload_put_headers(
    upload_method: str,
    upload_url: str,
    base_url: str,
    token: str | None,
    content_length: int,
    extra_headers: dict[str, str] | list[tuple[str, str]] | None = None,
) -> dict[str, str]:
    parsed_upload = urllib.parse.urlsplit(upload_url)
    parsed_base = urllib.parse.urlsplit(base_url)
    if parsed_upload.scheme not in {"http", "https"} or not parsed_upload.netloc:
        raise ValueError(f"upload_url must be an http(s) URL, got '{upload_url}'")

    headers: dict[str, str] = {}
    lower_to_key: dict[str, str] = {}

    def _set_header(name: str, value: str) -> None:
        low = name.lower()
        existing = lower_to_key.get(low)
        if existing is not None:
            del headers[existing]
        headers[name] = value
        lower_to_key[low] = name

    for k, v in parse_presigned_headers(extra_headers):
        _set_header(k, v)

    if "content-length" not in lower_to_key:
        _set_header("Content-Length", str(content_length))

    is_same_origin = (
        parsed_upload.scheme.lower() == parsed_base.scheme.lower()
        and parsed_upload.netloc.lower() == parsed_base.netloc.lower()
    )
    if upload_method != "presigned":
        if "content-type" not in lower_to_key:
            _set_header("Content-Type", "video/mp4")
        if token and is_same_origin:
            _set_header("Authorization", f"Bearer {token}")
    return headers


def _http_put_file(
    url: str,
    file_path: Path,
    headers: dict[str, str],
    timeout: float = 120.0,
) -> None:
    parsed = urllib.parse.urlsplit(url)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise ValueError(f"upload URL must be http(s): '{url}'")
    path_and_query = parsed.path or "/"
    if parsed.query:
        path_and_query = f"{path_and_query}?{parsed.query}"

    conn: http.client.HTTPConnection
    if parsed.scheme == "https":
        conn = http.client.HTTPSConnection(parsed.netloc, timeout=timeout)
    else:
        conn = http.client.HTTPConnection(parsed.netloc, timeout=timeout)

    has_explicit_host = any(k.lower() == "host" for k in headers)
    try:
        conn.putrequest("PUT", path_and_query, skip_host=has_explicit_host)
        for k, v in headers.items():
            conn.putheader(k, v)
        conn.endheaders()
        with file_path.open("rb") as fh:
            while True:
                chunk = fh.read(UPLOAD_CHUNK_BYTES)
                if not chunk:
                    break
                conn.send(chunk)
        resp = conn.getresponse()
        body = resp.read().decode("utf-8", errors="replace")
        if not (200 <= resp.status < 300):
            raise RuntimeError(f"upload PUT failed with HTTP {resp.status}: {body[:300]}")
    finally:
        conn.close()


def extract_timeline_stage_timings(
    timeline_payload: dict[str, Any],
    client_upload_ms: float,
) -> tuple[float, float, float, float, dict[str, float]]:
    raw_timings = timeline_payload.get("stage_timings")
    if not isinstance(raw_timings, dict) or not raw_timings:
        video_obj = timeline_payload.get("video")
        if isinstance(video_obj, dict) and isinstance(video_obj.get("stage_timings_json"), str):
            try:
                parsed = json.loads(video_obj["stage_timings_json"])
                if isinstance(parsed, dict):
                    raw_timings = parsed
            except json.JSONDecodeError:
                raw_timings = {}
    if not isinstance(raw_timings, dict):
        raw_timings = {}

    stage_timings: dict[str, float] = {"client_upload_ms": client_upload_ms}
    for k, v in raw_timings.items():
        if isinstance(v, (int, float)):
            stage_timings[str(k)] = float(v)

    download_ms = round(
        stage_timings.get("download", 0.0) + stage_timings.get("stitch_download", 0.0),
        2,
    )
    has_server_upload = "upload" in stage_timings or "split_upload" in stage_timings
    upload_ms = round(
        (stage_timings.get("upload", 0.0) + stage_timings.get("split_upload", 0.0))
        if has_server_upload
        else client_upload_ms,
        2,
    )
    encode_ms = round(
        stage_timings.get("transcode", 0.0)
        + stage_timings.get("split", 0.0)
        + stage_timings.get("stitch_concat", 0.0),
        2,
    )
    package_ms = round(stage_timings.get("package", 0.0), 2)
    return download_ms, upload_ms, encode_ms, package_ms, stage_timings


def run_api_benchmark(args: argparse.Namespace, repo_root: Path, staging: Path) -> BenchmarkResult:
    if not args.api_url:
        raise ValueError("--api-url is required in api mode")
    base_url = args.api_url.rstrip("/")
    token = args.api_token or os.environ.get("STREAM_API_TOKEN")
    rungs = parse_rungs(args.rungs)
    hw = detect_hardware()

    if args.generate_input:
        if not shutil.which("ffmpeg") or not shutil.which("ffprobe"):
            raise RuntimeError("--generate-input requires 'ffmpeg' and 'ffprobe' on PATH")
        w, h = parse_resolution(args.resolution)
        input_path = staging / "synthetic_input.mp4"
        generate_synthetic_input(input_path, args.duration_secs, w, h, args.source_fps)
        duration_secs, _, _, _ = probe_media(input_path)
    else:
        if not args.input:
            raise ValueError("either --input or --generate-input is required in api mode")
        input_path = Path(args.input).resolve()
        if not input_path.is_file():
            raise FileNotFoundError(f"input file does not exist: {input_path}")
        duration_secs = args.duration_secs
        if shutil.which("ffprobe"):
            duration_secs, _, _, _ = probe_media(input_path)

    file_size = input_path.stat().st_size
    t_total_start = time.perf_counter()

    t_upload_start = time.perf_counter()
    created = _http_json(
        f"{base_url}/v1/videos",
        method="POST",
        payload={
            "title": f"benchmark-{int(time.time())}",
            "filename": input_path.name,
            "size_bytes": file_size,
            "content_type": "video/mp4",
        },
        token=token,
    )
    video_id = str(created["video_id"])
    upload_method = str(created.get("upload_method", "tus"))
    if upload_method == "multipart_presigned":
        raise RuntimeError(
            "control-plane returned upload_method='multipart_presigned'; benchmark_transcode.py --mode api "
            "supports single-PUT 'tus' and 'presigned' uploads (use a smaller test input or configure direct upload)"
        )

    upload_url = resolve_api_url(base_url, str(created["upload_url"]))
    presigned_put = created.get("presigned_put")
    extra_headers = (
        presigned_put.get("headers")
        if isinstance(presigned_put, dict)
        else None
    )
    put_headers = build_upload_put_headers(
        upload_method=upload_method,
        upload_url=upload_url,
        base_url=base_url,
        token=token,
        content_length=file_size,
        extra_headers=extra_headers,
    )
    _http_put_file(upload_url, input_path, headers=put_headers, timeout=args.timeout_secs)

    complete_url = created.get("complete_url")
    if complete_url:
        _http_json(
            resolve_api_url(base_url, str(complete_url)),
            method="POST",
            payload={},
            token=token,
        )
    client_upload_ms = round((time.perf_counter() - t_upload_start) * 1000.0, 2)

    deadline = time.monotonic() + args.timeout_secs
    status = "queued"
    while time.monotonic() < deadline:
        video_info = _http_json(f"{base_url}/v1/videos/{video_id}", token=token)
        status = str(video_info.get("status", "")).lower()
        if status == "ready":
            break
        if status in {"failed", "cancelled"}:
            raise RuntimeError(f"video {video_id} ended with status={status}: {video_info}")
        time.sleep(max(args.poll_interval_secs, 0.2))
    else:
        raise TimeoutError(f"timed out waiting for video {video_id} (last status={status})")

    total_ms = round((time.perf_counter() - t_total_start) * 1000.0, 2)

    # Best-effort fetch of server-side stage timings from /v1/admin/videos/{id}/timeline if authorized.
    timeline_payload: dict[str, Any] = {}
    try:
        timeline_payload = _http_json(
            f"{base_url}/v1/admin/videos/{video_id}/timeline",
            token=token,
        )
    except (urllib.error.URLError, urllib.error.HTTPError, ValueError):
        pass

    download_ms, upload_ms, encode_ms, package_ms, stage_timings = extract_timeline_stage_timings(
        timeline_payload, client_upload_ms
    )

    return BenchmarkResult(
        timestamp_utc=datetime.now(timezone.utc).isoformat(),
        git_sha=detect_git_sha(repo_root),
        mode="api",
        encoder=args.encoder,
        preset=args.preset,
        hardware=hw,
        rungs=[r.name for r in rungs],
        max_fps=args.max_fps,
        distributed_chunking=bool(args.distributed_chunking),
        packager=args.packager,
        duration_secs=round(duration_secs, 3),
        download_ms=download_ms,
        upload_ms=upload_ms,
        upload_download_ms=round(download_ms + upload_ms, 2),
        encode_ms=encode_ms,
        package_ms=package_ms,
        total_ms=total_ms,
        peak_rss_mb=measure_children_peak_rss_mb(),
        staging_disk_gib=bytes_to_gib(file_size),
        stage_timings_ms=stage_timings,
        notes="peak_rss_mb reports RUSAGE_CHILDREN.ru_maxrss (peak single-child lifetime RSS)",
    )


def run_dry_run_benchmark(args: argparse.Namespace, repo_root: Path) -> BenchmarkResult:
    rungs = parse_rungs(args.rungs)
    hw = detect_hardware()
    return BenchmarkResult(
        timestamp_utc=datetime.now(timezone.utc).isoformat(),
        git_sha=detect_git_sha(repo_root),
        mode="dry-run",
        encoder=args.encoder,
        preset=args.preset,
        hardware=hw,
        rungs=[r.name for r in rungs],
        max_fps=args.max_fps,
        distributed_chunking=bool(args.distributed_chunking),
        packager=args.packager,
        duration_secs=round(args.duration_secs, 3),
        download_ms=0.0,
        upload_ms=0.0,
        upload_download_ms=0.0,
        encode_ms=0.0,
        package_ms=0.0,
        total_ms=0.0,
        peak_rss_mb=measure_children_peak_rss_mb(),
        staging_disk_gib=0.0,
        stage_timings_ms={},
        notes="dry-run: no encoder or API requests executed",
    )


def render_markdown(result: BenchmarkResult) -> str:
    hw = result.hardware
    max_fps_label = str(result.max_fps) if result.max_fps is not None else "uncapped"
    lines = [
        "# Transcode Benchmark Report",
        "",
        f"- **Timestamp (UTC):** `{result.timestamp_utc}`",
        f"- **Git SHA:** `{result.git_sha}`",
        f"- **Mode:** `{result.mode}`",
        f"- **Hardware:** `{hw.cpu_model}` ({hw.cpu_cores} cores, {hw.ram_gib:.2f} GiB RAM, GPU: `{hw.gpu}`, {hw.os}/{hw.arch})",
        "",
        "| Metric | Value |",
        "|---|---|",
        f"| Encoder / Preset | `{result.encoder}` / `{result.preset}` |",
        f"| Rungs | `{', '.join(result.rungs)}` |",
        f"| `max_fps` | `{max_fps_label}` |",
        f"| Distributed Chunking | `{result.distributed_chunking}` |",
        f"| Packager | `{result.packager}` |",
        f"| Source Duration (s) | `{result.duration_secs:.3f}` |",
        f"| S3/Storage Download (ms) | `{result.download_ms:.2f}` |",
        f"| S3/Storage Upload (ms) | `{result.upload_ms:.2f}` |",
        f"| Upload+Download Total (ms) | `{result.upload_download_ms:.2f}` |",
        f"| Encode (ms) | `{result.encode_ms:.2f}` |",
        f"| Package (ms) | `{result.package_ms:.2f}` |",
        f"| Total Wall Time (ms) | `{result.total_ms:.2f}` |",
        f"| Peak RSS (MB) | `{result.peak_rss_mb:.2f}` |",
        f"| Peak Aggregate Child RSS (MB) | `{result.aggregate_rss_mb:.2f}` |"
        if result.aggregate_rss_mb is not None
        else "| Peak Aggregate Child RSS (MB) | `n/a` |",
        f"| Staging Disk (GiB) | `{result.staging_disk_gib:.6f}` |",
    ]
    if result.stage_timings_ms:
        lines.extend(["", "## Stage Breakdown", "", "| Stage | Elapsed (ms) |", "|---|---|"])
        for stage, elapsed in sorted(result.stage_timings_ms.items()):
            lines.append(f"| `{stage}` | `{elapsed:.2f}` |")
    if result.notes:
        lines.extend(["", f"> {result.notes}"])
    lines.append("")
    return "\n".join(lines)


def run_self_test() -> None:
    assert ru_maxrss_to_mb(104_857_600, "darwin") == 100.0
    assert ru_maxrss_to_mb(102_400, "linux") == 100.0
    assert bytes_to_gib(1024**3) == 1.0
    rungs = parse_rungs("1080p,720p,640x360@800")
    assert [r.name for r in rungs] == ["1080p", "720p", "360p"]
    assert rungs[2].bitrate_kbps == 800

    sample = BenchmarkResult(
        timestamp_utc="2026-12-09T00:00:00+00:00",
        git_sha="deadbeef",
        mode="dry-run",
        encoder="cpu",
        preset="veryfast",
        hardware=HardwareInfo("Darwin", "arm64", "Apple M2", 8, 8.0, "Apple Silicon / VideoToolbox"),
        rungs=["720p", "360p"],
        max_fps=30,
        distributed_chunking=True,
        packager="ffmpeg",
        duration_secs=12.0,
        download_ms=10.5,
        upload_ms=25.5,
        upload_download_ms=36.0,
        encode_ms=1200.0,
        package_ms=180.0,
        total_ms=1416.0,
        peak_rss_mb=245.5,
        staging_disk_gib=0.0125,
        stage_timings_ms={"stitch_concat_ms": 42.0},
    )
    payload = asdict(sample)
    required_keys = {
        "timestamp_utc",
        "git_sha",
        "encoder",
        "hardware",
        "rungs",
        "max_fps",
        "distributed_chunking",
        "duration_secs",
        "upload_download_ms",
        "encode_ms",
        "package_ms",
        "total_ms",
        "peak_rss_mb",
        "staging_disk_gib",
    }
    missing = required_keys - set(payload.keys())
    assert not missing, f"missing keys: {missing}"

    md = render_markdown(sample)
    assert "| Encode (ms) | `1200.00` |" in md
    assert "| Peak RSS (MB) | `245.50` |" in md
    assert "| Staging Disk (GiB) | `0.012500` |" in md
    assert "| `stitch_concat_ms` | `42.00` |" in md

    # Verify presigned PUT headers omit Authorization, support both list-of-pairs and dict forms,
    # deduplicate case-insensitively, and avoid cross-origin token leaks.
    presigned_pairs_hdrs = build_upload_put_headers(
        upload_method="presigned",
        upload_url="https://bucket.s3.amazonaws.com/key?X-Amz-Signature=abc",
        base_url="https://api.example.com",
        token="secret-bearer",
        content_length=12,
        extra_headers=[
            ["content-type", "video/mp4"],
            ["content-length", "12"],
            ["x-amz-acl", "private"],
            ["host", "bucket.s3.amazonaws.com"],
        ],
    )
    assert "Authorization" not in presigned_pairs_hdrs
    assert [k.lower() for k in presigned_pairs_hdrs].count("content-length") == 1
    assert presigned_pairs_hdrs["content-length"] == "12"
    assert presigned_pairs_hdrs["content-type"] == "video/mp4"
    assert presigned_pairs_hdrs["x-amz-acl"] == "private"
    assert presigned_pairs_hdrs["host"] == "bucket.s3.amazonaws.com"

    presigned_dict_hdrs = build_upload_put_headers(
        upload_method="presigned",
        upload_url="https://bucket.s3.amazonaws.com/key?X-Amz-Signature=abc",
        base_url="https://api.example.com",
        token="secret-bearer",
        content_length=1024,
        extra_headers={"Content-Type": "video/mp4"},
    )
    assert "Authorization" not in presigned_dict_hdrs
    assert presigned_dict_hdrs["Content-Length"] == "1024"
    assert presigned_dict_hdrs["Content-Type"] == "video/mp4"

    # Verify resolve_api_url root-relative resolution and protocol-relative rejection.
    assert (
        resolve_api_url("https://api.example.com/subpath", "/v1/uploads/up_1")
        == "https://api.example.com/v1/uploads/up_1"
    )
    assert (
        resolve_api_url("https://api.example.com", "https://s3.example.com/obj")
        == "https://s3.example.com/obj"
    )
    try:
        resolve_api_url("https://api.example.com", "//evil.example.com/steal")
        raise AssertionError("expected protocol-relative URL rejection")
    except ValueError:
        pass

    tus_hdrs = build_upload_put_headers(
        upload_method="tus",
        upload_url="https://api.example.com/v1/uploads/up_1",
        base_url="https://api.example.com",
        token="secret-bearer",
        content_length=2048,
    )
    assert tus_hdrs["Authorization"] == "Bearer secret-bearer"
    assert tus_hdrs["Content-Length"] == "2048"

    cross_origin_tus = build_upload_put_headers(
        upload_method="tus",
        upload_url="https://other.example.com/v1/uploads/up_1",
        base_url="https://api.example.com",
        token="secret-bearer",
        content_length=2048,
    )
    assert "Authorization" not in cross_origin_tus

    # Verify /v1/admin/videos/{id}/timeline stage_timings extraction.
    dl, ul, enc, pkg, st = extract_timeline_stage_timings(
        {
            "stage_timings": {
                "download": 100.0,
                "stitch_download": 50.0,
                "split": 30.0,
                "transcode": 400.0,
                "stitch_concat": 70.0,
                "package": 80.0,
                "split_upload": 40.0,
                "upload": 60.0,
            }
        },
        client_upload_ms=250.0,
    )
    assert dl == 150.0
    assert ul == 100.0
    assert enc == 500.0
    assert pkg == 80.0
    assert st["client_upload_ms"] == 250.0

    # Fallback to client_upload_ms when server upload timings are absent.
    _, ul_fallback, _, _, _ = extract_timeline_stage_timings({"stage_timings": {"package": 12.0}}, 321.5)
    assert ul_fallback == 321.5

    # Verify single-pass ladder emits fMP4 movflags when faststart=False and include_audio=True.
    ladder_cmd = _build_ladder_cmd(
        Path("/tmp/in.mp4"),
        Path("/tmp/out"),
        parse_rungs("360p"),
        "libx264",
        "veryfast",
        30,
        2,
        include_audio=True,
        faststart=False,
    )
    assert "+faststart" not in ladder_cmd
    assert ladder_cmd.count(DIRECT_CMAF_MOVFLAGS) == 2

    # Verify aggregate concurrent descendant RSS helper & markdown row rendering.
    parsed_rows = _parse_ps_rss_rows("  100 1 20480\n  200 100 51200\n  201 100 30720\n  202 200 20480\n  999 1 999999\n")
    assert sum_descendant_rss_mb(100, parsed_rows) == 100.0
    md_with_agg = render_markdown(
        BenchmarkResult(
            timestamp_utc="2026-01-01T00:00:00+00:00",
            git_sha="deadbee",
            mode="local",
            encoder="libx264",
            preset="veryfast",
            hardware=HardwareInfo("linux", "x86_64", "test", 4, 8.0, "none"),
            rungs=["360p"],
            max_fps=None,
            distributed_chunking=True,
            packager="ffmpeg",
            duration_secs=10.0,
            download_ms=0.0,
            upload_ms=0.0,
            upload_download_ms=0.0,
            encode_ms=100.0,
            package_ms=20.0,
            total_ms=120.0,
            peak_rss_mb=50.0,
            aggregate_rss_mb=100.0,
            staging_disk_gib=0.01,
        )
    )
    assert "| Peak Aggregate Child RSS (MB) | `100.00` |" in md_with_agg


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Reproducible transcode & CMAF packaging benchmark harness.",
        epilog=(
            "Note: peak_rss_mb reports resource.getrusage(RUSAGE_CHILDREN).ru_maxrss, "
            "which is the peak resident set size of any single terminated child process."
        ),
    )
    parser.add_argument(
        "--mode",
        choices=["local", "api", "dry-run"],
        default="local",
        help="Benchmark execution mode (default: local).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Alias for --mode dry-run.",
    )
    parser.add_argument(
        "--self-test",
        action="store_true",
        help="Run built-in schema and helper self-tests and exit.",
    )
    parser.add_argument("--input", help="Path to local input media file.")
    parser.add_argument(
        "--generate-input",
        action="store_true",
        help="Generate synthetic H.264/AAC MP4 input using ffmpeg lavfi.",
    )
    parser.add_argument("--duration-secs", type=float, default=12.0)
    parser.add_argument("--resolution", default="1280x720")
    parser.add_argument("--source-fps", type=int, default=30)
    parser.add_argument("--rungs", default="720p,360p")
    parser.add_argument(
        "--encoder",
        choices=["auto", "cpu", "libx264", "nvenc", "qsv", "vaapi", "videotoolbox"],
        default="cpu",
    )
    parser.add_argument("--preset", default="veryfast")
    parser.add_argument("--max-fps", type=int, default=None)
    parser.add_argument("--distributed-chunking", action="store_true")
    parser.add_argument("--chunk-secs", type=int, default=4)
    parser.add_argument("--parallel-chunks", type=int, default=2)
    parser.add_argument("--segment-secs", type=int, default=2)
    parser.add_argument(
        "--packager",
        choices=["auto", "ffmpeg", "shaka"],
        default="auto",
    )
    parser.add_argument("--api-url", help="Control-plane base URL for --mode api.")
    parser.add_argument(
        "--api-token",
        help="Optional bearer token for --mode api (falls back to STREAM_API_TOKEN).",
    )
    parser.add_argument("--poll-interval-secs", type=float, default=1.0)
    parser.add_argument("--timeout-secs", type=float, default=600.0)
    parser.add_argument("--staging-dir", help="Optional staging directory path.")
    parser.add_argument(
        "--keep-staging",
        action="store_true",
        help="Preserve temporary staging directory after run.",
    )
    parser.add_argument("--json-out", help="Write JSON benchmark report to this path.")
    parser.add_argument("--markdown-out", help="Write Markdown benchmark report to this path.")
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.self_test:
        run_self_test()
        print("benchmark_transcode.py self-test: OK")
        return 0

    mode = "dry-run" if args.dry_run else args.mode
    repo_root = Path(__file__).resolve().parent.parent

    if mode == "dry-run":
        result = run_dry_run_benchmark(args, repo_root)
    else:
        temp_ctx: tempfile.TemporaryDirectory[str] | None = None
        if args.staging_dir:
            staging = Path(args.staging_dir).resolve()
            staging.mkdir(parents=True, exist_ok=True)
        else:
            temp_ctx = tempfile.TemporaryDirectory(prefix="bench_transcode_")
            staging = Path(temp_ctx.name)
        try:
            if mode == "local":
                result = run_local_benchmark(args, repo_root, staging)
            else:
                result = run_api_benchmark(args, repo_root, staging)
        finally:
            if temp_ctx is not None:
                if args.keep_staging:
                    print(f"Preserved staging dir: {staging}", file=sys.stderr)
                else:
                    temp_ctx.cleanup()

    json_text = json.dumps(asdict(result), indent=2) + "\n"
    md_text = render_markdown(result)

    if args.json_out:
        out_p = Path(args.json_out)
        out_p.parent.mkdir(parents=True, exist_ok=True)
        out_p.write_text(json_text, encoding="utf-8")
    if args.markdown_out:
        out_p = Path(args.markdown_out)
        out_p.parent.mkdir(parents=True, exist_ok=True)
        out_p.write_text(md_text, encoding="utf-8")

    if not args.json_out and not args.markdown_out:
        print(md_text)
        print(json_text, end="")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
