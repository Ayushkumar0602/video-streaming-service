//! Sandboxed subprocess runner with process-group isolation, `killpg` cleanup,
//! bounded stdout/stderr capture, wall-clock timeouts, and FFmpeg protocol whitelisting.

use std::collections::VecDeque;
use std::path::Path;
use std::process::{ExitStatus, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use stream_core::{CoreError, CoreResult};
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::process::{Child, Command};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

/// Default wall-clock timeout for fast probe/capability invocations (`60s`).
pub const DEFAULT_PROBE_TIMEOUT: Duration = Duration::from_secs(60);
/// Default wall-clock timeout for transcode/package subprocesses (`7200s` = 2 hours).
pub const DEFAULT_TRANSCODE_TIMEOUT: Duration = Duration::from_secs(7200);
/// Default bounded stdout buffer cap for probe/capability invocations (`4 MiB`).
pub const DEFAULT_MAX_STDOUT_BYTES: usize = 4 * 1024 * 1024;
/// Default bounded stdout buffer cap for transcode progress output (`16 MiB`).
pub const DEFAULT_TRANSCODE_MAX_STDOUT_BYTES: usize = 16 * 1024 * 1024;
/// Default bounded stderr byte cap before draining and discarding (`1 MiB`).
pub const DEFAULT_MAX_STDERR_BYTES: usize = 1024 * 1024;
/// Default number of stderr tail lines retained for diagnostics.
pub const DEFAULT_STDERR_TAIL_LINES: usize = 30;
/// Maximum line length buffered before truncating an overlong line (`8 KiB`).
pub const MAX_LINE_BYTES: usize = 8 * 1024;
/// Whitelist permitting only local filesystem paths and standard pipes.
pub const FILE_PIPE_PROTOCOL_WHITELIST: &str = "file,pipe";
/// Whitelist permitting local filesystem paths, standard pipes, and `lavfi` synthetic probes.
pub const FILE_PIPE_LAVFI_PROTOCOL_WHITELIST: &str = "file,pipe,lavfi";
/// Safe FFmpeg demuxer whitelist for user-supplied media files (excludes `hls`, `dash`, `concat`, `rtp`, `rtsp`, `sdp`, `tty`, `image2`).
pub const USER_MEDIA_FORMAT_WHITELIST: &str =
    "mov,mp4,m4a,3gp,3g2,mj2,matroska,webm,mpegts,avi,flv,ogg,wav,aac,mp3,flac";
/// Conservative `ffprobe` / `ffmpeg` `-probesize` cap (`10 MB`) for untrusted containers.
pub const USER_MEDIA_PROBE_SIZE_BYTES: &str = "10000000";
/// Conservative `ffprobe` / `ffmpeg` `-analyzeduration` cap (`10s` in microseconds).
pub const USER_MEDIA_ANALYZE_DURATION_US: &str = "10000000";
/// Restricted FFmpeg demuxer whitelist for internal `concat` stitching of encoded MP4 rungs.
pub const CONCAT_FORMAT_WHITELIST: &str = "concat,mov,mp4,m4a,3gp,3g2,mj2";

const IO_CHUNK_BYTES: usize = 8 * 1024;

/// Resource, timeout, and output-capture limits applied to a sandboxed subprocess.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SubprocessLimits {
    pub timeout: Duration,
    pub max_stdout_bytes: usize,
    pub max_stderr_bytes: usize,
    pub stderr_tail_lines: usize,
}

impl Default for SubprocessLimits {
    fn default() -> Self {
        Self::for_probe(DEFAULT_PROBE_TIMEOUT)
    }
}

impl SubprocessLimits {
    /// Limits tuned for short metadata or capability probe commands.
    pub fn for_probe(timeout: Duration) -> Self {
        Self {
            timeout: non_zero_timeout(timeout, DEFAULT_PROBE_TIMEOUT),
            max_stdout_bytes: DEFAULT_MAX_STDOUT_BYTES,
            max_stderr_bytes: DEFAULT_MAX_STDERR_BYTES,
            stderr_tail_lines: DEFAULT_STDERR_TAIL_LINES,
        }
    }

    /// Limits tuned for long-running transcode or packaging subprocesses.
    pub fn for_transcode(timeout: Duration) -> Self {
        Self {
            timeout: non_zero_timeout(timeout, DEFAULT_TRANSCODE_TIMEOUT),
            max_stdout_bytes: DEFAULT_TRANSCODE_MAX_STDOUT_BYTES,
            max_stderr_bytes: DEFAULT_MAX_STDERR_BYTES,
            stderr_tail_lines: DEFAULT_STDERR_TAIL_LINES,
        }
    }
}

fn non_zero_timeout(timeout: Duration, fallback: Duration) -> Duration {
    if timeout.is_zero() {
        fallback
    } else {
        timeout
    }
}

/// Captured exit status and bounded stdout/stderr output from [`run_sandboxed_command`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SandboxedOutput {
    pub status: ExitStatus,
    pub stdout: Vec<u8>,
    pub stderr_tail: Vec<String>,
    pub stdout_truncated: bool,
    pub stderr_truncated: bool,
}

impl SandboxedOutput {
    /// Joins retained stderr tail lines with `\n` for concise error diagnostics.
    pub fn stderr_tail_joined(&self) -> String {
        self.stderr_tail.join("\n")
    }
}

/// Validates that `path` is a safe local filesystem path (not a URI or FFmpeg protocol
/// specifier, control character, or non-regular file such as a directory/FIFO/socket)
/// before passing it to `ffprobe` or `ffmpeg`.
pub fn validate_local_media_input_path(path: &Path) -> CoreResult<()> {
    let raw = path.to_string_lossy();
    if raw.trim().is_empty() {
        return Err(CoreError::Validation(
            "media input path must not be empty".to_string(),
        ));
    }
    if raw.contains('\0') || raw.contains('\n') || raw.contains('\r') {
        return Err(CoreError::Validation(
            "media input path contains unsupported control character".to_string(),
        ));
    }
    if raw.trim_start().starts_with('-') {
        return Err(CoreError::Validation(format!(
            "media input path must not start with '-' flag prefix: '{}'",
            path.display()
        )));
    }
    if has_uri_or_ffmpeg_protocol_scheme(&raw) {
        return Err(CoreError::Validation(format!(
            "media input path must be a local filesystem path without a URI or protocol scheme: '{}'",
            path.display()
        )));
    }

    match std::fs::symlink_metadata(path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(CoreError::Validation(format!(
                    "media input path must not be a symbolic link: '{}'",
                    path.display()
                )));
            }
            if !meta.file_type().is_file() {
                return Err(CoreError::Validation(format!(
                    "media input path is not a regular file: '{}'",
                    path.display()
                )));
            }
            match std::fs::File::open(path) {
                Ok(_) => {}
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                Err(err) => {
                    return Err(CoreError::Validation(format!(
                        "media input path is unreadable '{}': {err}",
                        path.display()
                    )));
                }
            }
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(err) => {
            return Err(CoreError::Validation(format!(
                "cannot inspect media input path '{}': {err}",
                path.display()
            )));
        }
    }

    Ok(())
}

/// Validates that `path` is a safe local path pointing to an **existing** non-symlink regular file.
pub fn validate_existing_media_input_path(path: &Path) -> CoreResult<()> {
    validate_local_media_input_path(path)?;
    match std::fs::symlink_metadata(path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(CoreError::Validation(format!(
                    "media input path must not be a symbolic link: '{}'",
                    path.display()
                )));
            }
            if !meta.file_type().is_file() {
                return Err(CoreError::Validation(format!(
                    "media input path is not a regular file: '{}'",
                    path.display()
                )));
            }
            std::fs::File::open(path).map_err(|err| {
                CoreError::Media(format!(
                    "media input path is unreadable '{}': {err}",
                    path.display()
                ))
            })?;
            Ok(())
        }
        Err(err) => Err(CoreError::Media(format!(
            "media input path is inaccessible '{}': {err}",
            path.display()
        ))),
    }
}

pub(crate) fn has_uri_or_ffmpeg_protocol_scheme(raw: &str) -> bool {
    let trimmed = raw.trim_start();
    if trimmed.contains("://") {
        return true;
    }
    // Reject FFmpeg pseudo-protocol prefixes before any path separator (`file:...`, `pipe:...`,
    // `concat:...`, `subfile,...:...`, `data:...`, etc.), while permitting Windows drive letters (`C:\`).
    let first_segment = trimmed.split(['/', '\\']).next().unwrap_or(trimmed);
    if let Some((prefix, _)) = first_segment.split_once(':') {
        let is_windows_drive = prefix.len() == 1 && prefix.bytes().all(|b| b.is_ascii_alphabetic());
        if !is_windows_drive
            && prefix.len() >= 2
            && prefix
                .bytes()
                .next()
                .is_some_and(|b| b.is_ascii_alphabetic())
            && prefix
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.' | b','))
        {
            return true;
        }
    }
    false
}

/// Inserts `["-protocol_whitelist", "file,pipe"]` before every `-i` input argument
/// unless `-protocol_whitelist` is already configured for that input.
pub fn harden_ffmpeg_input_args(args: &mut Vec<String>) {
    harden_ffmpeg_input_args_with_whitelists(args, FILE_PIPE_PROTOCOL_WHITELIST, None);
}

/// Inserts `["-protocol_whitelist", "file,pipe"]` and `["-format_whitelist", USER_MEDIA_FORMAT_WHITELIST]`
/// before every `-i` input argument unless already configured for that input.
pub fn harden_user_media_input_args(args: &mut Vec<String>) {
    harden_ffmpeg_input_args_with_whitelists(
        args,
        FILE_PIPE_PROTOCOL_WHITELIST,
        Some(USER_MEDIA_FORMAT_WHITELIST),
    );
}

/// Inserts `["-protocol_whitelist", whitelist]` before every `-i` input argument
/// unless `-protocol_whitelist` is already present in that input's option slice.
pub fn harden_ffmpeg_input_args_with_whitelist(args: &mut Vec<String>, whitelist: &str) {
    harden_ffmpeg_input_args_with_whitelists(args, whitelist, None);
}

/// Inserts `["-protocol_whitelist", protocol_whitelist]` and optional
/// `["-format_whitelist", format_whitelist]` before every `-i` input argument
/// unless already present in that input's option slice.
pub fn harden_ffmpeg_input_args_with_whitelists(
    args: &mut Vec<String>,
    protocol_whitelist: &str,
    format_whitelist: Option<&str>,
) {
    let mut idx = 0usize;
    let mut segment_start = 0usize;

    while idx < args.len() {
        if args[idx] == "-i" {
            let has_proto = args[segment_start..idx]
                .iter()
                .any(|arg| arg == "-protocol_whitelist");
            if !has_proto {
                args.insert(idx, protocol_whitelist.to_string());
                args.insert(idx, "-protocol_whitelist".to_string());
                idx += 2;
            }
            if let Some(fmt_whitelist) = format_whitelist {
                let has_fmt = args[segment_start..idx]
                    .iter()
                    .any(|arg| arg == "-format_whitelist");
                if !has_fmt {
                    args.insert(idx, fmt_whitelist.to_string());
                    args.insert(idx, "-format_whitelist".to_string());
                    idx += 2;
                }
                let has_probesize = args[segment_start..idx]
                    .iter()
                    .any(|arg| arg == "-probesize");
                if !has_probesize {
                    args.insert(idx, USER_MEDIA_PROBE_SIZE_BYTES.to_string());
                    args.insert(idx, "-probesize".to_string());
                    idx += 2;
                }
                let has_analyze = args[segment_start..idx]
                    .iter()
                    .any(|arg| arg == "-analyzeduration");
                if !has_analyze {
                    args.insert(idx, USER_MEDIA_ANALYZE_DURATION_US.to_string());
                    args.insert(idx, "-analyzeduration".to_string());
                    idx += 2;
                }
            }
            // Advance past `-i` and its input operand so each input has independent options.
            idx = (idx + 2).min(args.len());
            segment_start = idx;
        } else {
            idx += 1;
        }
    }
}

/// Callback invoked for each bounded stdout line emitted by a sandboxed command.
pub type StdoutLineCallback = Box<dyn FnMut(&str) + Send>;

/// Executes `cmd` in its own process group (`process_group(0)`), with `Stdin::null()`,
/// bounded stdout/stderr capture (`AsyncReadExt::take` + 8 KiB line cap), wall-clock
/// `tokio::time::timeout`, and `SIGKILL` over the entire process group on timeout,
/// cancellation, or future drop.
pub async fn run_sandboxed_command(
    mut cmd: Command,
    limits: SubprocessLimits,
    cancel: &CancellationToken,
    on_stdout_line: Option<StdoutLineCallback>,
) -> CoreResult<SandboxedOutput> {
    if cancel.is_cancelled() {
        return Err(CoreError::Cancelled);
    }

    cmd.stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    #[cfg(unix)]
    {
        let cpu_cap_secs = limits
            .timeout
            .as_secs()
            .saturating_add(60)
            .clamp(30, 86_400) as libc::rlim_t;
        cmd.process_group(0);
        // SAFETY: `pre_exec` runs right before `exec` in the forked child; `getrlimit`/`setrlimit`
        // are async-signal-safe and we clamp soft limits to `rlim_max` so unprivileged containers
        // never fail with EPERM.
        // nosemgrep: rust.lang.security.unsafe-usage.unsafe-usage
        unsafe {
            cmd.pre_exec(move || {
                apply_unix_rlimit(libc::RLIMIT_CORE, 0);
                apply_unix_rlimit(libc::RLIMIT_NOFILE, 1024);
                apply_unix_rlimit(libc::RLIMIT_CPU, cpu_cap_secs);
                apply_unix_rlimit(libc::RLIMIT_FSIZE, 64 * 1024 * 1024 * 1024);
                #[cfg(target_os = "linux")]
                apply_unix_rlimit(libc::RLIMIT_AS, 8 * 1024 * 1024 * 1024);
                Ok(())
            });
        }
    }

    let mut child = cmd
        .spawn()
        .map_err(|err| CoreError::Media(format!("failed to spawn subprocess: {err}")))?;
    let child_pid = child.id();
    let mut pg_guard = KillProcessGroupOnDrop::new(child_pid);
    let pg_handle = pg_guard.handle();

    let stdout_stream = child.stdout.take();
    let stderr_stream = child.stderr.take();

    let mut stdout_task = AbortOnDrop::new(tokio::spawn(async move {
        match stdout_stream {
            Some(stream) => {
                read_bounded_stdout(stream, limits.max_stdout_bytes, on_stdout_line).await
            }
            None => (Vec::new(), false),
        }
    }));

    let mut stderr_task = AbortOnDrop::new(tokio::spawn(async move {
        match stderr_stream {
            Some(stream) => {
                read_bounded_stderr(stream, limits.max_stderr_bytes, limits.stderr_tail_lines).await
            }
            None => (Vec::new(), false),
        }
    }));

    enum WaitOutcome {
        Cancelled,
        TimedOut,
        Completed(
            std::io::Result<ExitStatus>,
            (Vec<u8>, bool),
            (Vec<String>, bool),
        ),
    }

    let timeout_duration = non_zero_timeout(limits.timeout, DEFAULT_PROBE_TIMEOUT);
    let outcome = {
        let wait_and_drain = async {
            let status_res = child.wait().await;
            let stdout_res = stdout_task.join().await.unwrap_or_default();
            let stderr_res = stderr_task.join().await.unwrap_or_default();
            // Disarm only after child AND stdout/stderr pipe-drain tasks finish so orphaned
            // grandchildren cannot survive beyond wait_and_drain.
            pg_handle.disarm();
            (status_res, stdout_res, stderr_res)
        };

        tokio::select! {
            biased;
            _ = cancel.cancelled() => WaitOutcome::Cancelled,
            res = tokio::time::timeout(timeout_duration, wait_and_drain) => match res {
                Ok((status_res, stdout_res, stderr_res)) => {
                    WaitOutcome::Completed(status_res, stdout_res, stderr_res)
                }
                Err(_) => WaitOutcome::TimedOut,
            }
        }
    };

    match outcome {
        WaitOutcome::Cancelled => {
            drop(stdout_task);
            drop(stderr_task);
            if pg_guard.is_armed() {
                kill_process_group_and_reap(child_pid, &mut child).await;
                pg_guard.disarm();
            }
            Err(CoreError::Cancelled)
        }
        WaitOutcome::TimedOut => {
            drop(stdout_task);
            drop(stderr_task);
            if pg_guard.is_armed() {
                kill_process_group_and_reap(child_pid, &mut child).await;
                pg_guard.disarm();
            }
            Err(CoreError::Timeout(format!(
                "subprocess exceeded timeout of {}ms",
                timeout_duration.as_millis()
            )))
        }
        WaitOutcome::Completed(
            status_res,
            (stdout, stdout_truncated),
            (stderr_tail, stderr_truncated),
        ) => {
            pg_guard.disarm();
            let status = status_res
                .map_err(|err| CoreError::Media(format!("failed awaiting subprocess: {err}")))?;
            Ok(SandboxedOutput {
                status,
                stdout,
                stderr_tail,
                stdout_truncated,
                stderr_truncated,
            })
        }
    }
}

#[cfg(all(unix, target_os = "linux", target_env = "gnu"))]
type UnixRlimitResource = libc::__rlimit_resource_t;
#[cfg(all(unix, not(all(target_os = "linux", target_env = "gnu"))))]
type UnixRlimitResource = libc::c_int;

#[cfg(unix)]
fn apply_unix_rlimit(resource: UnixRlimitResource, desired_soft: libc::rlim_t) {
    // SAFETY: zeroed `rlimit` is immediately populated by `libc::getrlimit`.
    // nosemgrep: rust.lang.security.unsafe-usage.unsafe-usage
    let mut cur = unsafe { std::mem::zeroed::<libc::rlimit>() };
    // SAFETY: `resource` is a valid POSIX/Unix RLIMIT constant and `cur` is a valid pointer.
    // nosemgrep: rust.lang.security.unsafe-usage.unsafe-usage
    if unsafe { libc::getrlimit(resource, &mut cur) } == 0 {
        let clamped_soft = if cur.rlim_max == libc::RLIM_INFINITY {
            desired_soft
        } else {
            desired_soft.min(cur.rlim_max)
        };
        if cur.rlim_cur > clamped_soft || resource == libc::RLIMIT_CORE {
            let next = libc::rlimit {
                rlim_cur: clamped_soft,
                rlim_max: cur.rlim_max,
            };
            // SAFETY: valid `resource` and `rlimit` struct with `rlim_cur <= rlim_max`.
            // nosemgrep: rust.lang.security.unsafe-usage.unsafe-usage
            let _ = unsafe { libc::setrlimit(resource, &next) };
        }
    }
}

async fn kill_process_group_and_reap(child_pid: Option<u32>, child: &mut Child) {
    kill_process_group(child_pid);
    let _ = child.kill().await;
    if child.id().is_some() {
        let _ = child.wait().await;
    }
}

fn kill_process_group(child_pid: Option<u32>) {
    #[cfg(unix)]
    if let Some(pid) = child_pid {
        if let Ok(pgid) = libc::pid_t::try_from(pid) {
            if pgid > 0 {
                // SAFETY: Subprocesses are spawned with `process_group(0)`, so `pgid == pid > 0`
                // targets only the isolated child process group rather than the caller's group.
                // nosemgrep: rust.lang.security.unsafe-usage.unsafe-usage
                unsafe {
                    libc::killpg(pgid, libc::SIGKILL);
                }
            }
        }
    }
    #[cfg(not(unix))]
    let _ = child_pid;
}

struct PgDisarmHandle {
    armed: Arc<AtomicBool>,
}

impl PgDisarmHandle {
    fn disarm(&self) {
        self.armed.store(false, Ordering::Release);
    }
}

struct KillProcessGroupOnDrop {
    child_pid: Option<u32>,
    armed: Arc<AtomicBool>,
}

impl KillProcessGroupOnDrop {
    fn new(child_pid: Option<u32>) -> Self {
        Self {
            child_pid,
            armed: Arc::new(AtomicBool::new(child_pid.is_some())),
        }
    }

    fn handle(&self) -> PgDisarmHandle {
        PgDisarmHandle {
            armed: Arc::clone(&self.armed),
        }
    }

    fn is_armed(&self) -> bool {
        self.armed.load(Ordering::Acquire)
    }

    fn disarm(&mut self) {
        self.armed.store(false, Ordering::Release);
        self.child_pid = None;
    }
}

impl Drop for KillProcessGroupOnDrop {
    fn drop(&mut self) {
        if self.armed.swap(false, Ordering::AcqRel) {
            if let Some(pid) = self.child_pid.take() {
                kill_process_group(Some(pid));
                #[cfg(unix)]
                if let Ok(raw_pid) = libc::pid_t::try_from(pid) {
                    if raw_pid > 0 {
                        // SAFETY: non-blocking reap avoids zombie leak on early Future drop.
                        unsafe {
                            let _ = libc::waitpid(raw_pid, std::ptr::null_mut(), libc::WNOHANG);
                        }
                    }
                }
            }
        }
    }
}

struct AbortOnDrop<T>(Option<JoinHandle<T>>);

impl<T> AbortOnDrop<T> {
    fn new(handle: JoinHandle<T>) -> Self {
        Self(Some(handle))
    }

    async fn join(&mut self) -> Option<T> {
        let handle = self.0.as_mut()?;
        let res = handle.await;
        self.0 = None;
        res.ok()
    }
}

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        if let Some(handle) = self.0.take() {
            handle.abort();
        }
    }
}

struct BoundedLineBuffer {
    max_line_bytes: usize,
    buf: Vec<u8>,
    line_truncated: bool,
}

impl BoundedLineBuffer {
    fn new(max_line_bytes: usize) -> Self {
        Self {
            max_line_bytes,
            buf: Vec::new(),
            line_truncated: false,
        }
    }

    fn feed(&mut self, mut bytes: &[u8], mut on_line: impl FnMut(&str)) {
        while let Some(pos) = bytes.iter().position(|&b| b == b'\n') {
            self.push_capped(&bytes[..pos]);
            self.emit(&mut on_line);
            bytes = &bytes[pos + 1..];
        }
        self.push_capped(bytes);
    }

    fn finish(&mut self, mut on_line: impl FnMut(&str)) {
        if !self.buf.is_empty() {
            self.emit(&mut on_line);
        }
    }

    fn push_capped(&mut self, segment: &[u8]) {
        let remaining = self.max_line_bytes.saturating_sub(self.buf.len());
        if remaining > 0 {
            let take_len = remaining.min(segment.len());
            self.buf.extend_from_slice(&segment[..take_len]);
        }
        if segment.len() > remaining {
            self.line_truncated = true;
        }
    }

    fn emit(&mut self, on_line: &mut impl FnMut(&str)) {
        if self.buf.last() == Some(&b'\r') {
            self.buf.pop();
        }
        let line = String::from_utf8_lossy(&self.buf);
        on_line(&line);
        self.buf.clear();
    }
}

async fn read_bounded_stdout<R: AsyncRead + Unpin>(
    mut reader: R,
    max_bytes: usize,
    mut on_stdout_line: Option<StdoutLineCallback>,
) -> (Vec<u8>, bool) {
    let mut out = Vec::new();
    let mut line_buf = on_stdout_line
        .as_ref()
        .map(|_| BoundedLineBuffer::new(MAX_LINE_BYTES));

    if max_bytes > 0 {
        let mut limited = (&mut reader).take(max_bytes as u64);
        let mut chunk = [0u8; IO_CHUNK_BYTES];
        loop {
            match limited.read(&mut chunk).await {
                Ok(0) => break,
                Ok(n) => {
                    let slice = &chunk[..n];
                    if let (Some(lb), Some(cb)) = (line_buf.as_mut(), on_stdout_line.as_deref_mut())
                    {
                        lb.feed(slice, cb);
                    } else {
                        out.extend_from_slice(slice);
                    }
                }
                Err(_) => break,
            }
        }
    }

    if let (Some(mut lb), Some(cb)) = (line_buf, on_stdout_line) {
        lb.finish(cb);
    }

    let truncated = drain_to_eof(&mut reader).await;
    (out, truncated)
}

async fn read_bounded_stderr<R: AsyncRead + Unpin>(
    mut reader: R,
    max_bytes: usize,
    max_tail_lines: usize,
) -> (Vec<String>, bool) {
    if max_tail_lines == 0 {
        let drained_any = drain_to_eof(&mut reader).await;
        return (Vec::new(), drained_any);
    }

    let mut tail = VecDeque::with_capacity(max_tail_lines.min(128));
    let mut line_buf = BoundedLineBuffer::new(MAX_LINE_BYTES);
    let mut chunk = [0u8; IO_CHUNK_BYTES];
    let mut total_bytes: u64 = 0;
    let mut lines_evicted = false;

    loop {
        match reader.read(&mut chunk).await {
            Ok(0) => break,
            Ok(n) => {
                total_bytes = total_bytes.saturating_add(n as u64);
                line_buf.feed(&chunk[..n], |line| {
                    if push_tail(&mut tail, max_tail_lines, line) {
                        lines_evicted = true;
                    }
                });
            }
            Err(_) => break,
        }
    }

    line_buf.finish(|line| {
        if push_tail(&mut tail, max_tail_lines, line) {
            lines_evicted = true;
        }
    });

    let truncated = lines_evicted
        || line_buf.line_truncated
        || (max_bytes > 0 && total_bytes > max_bytes as u64);
    (tail.into_iter().collect(), truncated)
}

fn push_tail(tail: &mut VecDeque<String>, max_tail_lines: usize, line: &str) -> bool {
    if max_tail_lines == 0 {
        return false;
    }
    let evicted = if tail.len() == max_tail_lines {
        tail.pop_front();
        true
    } else {
        false
    };
    tail.push_back(line.to_string());
    evicted
}

async fn drain_to_eof<R: AsyncRead + Unpin>(reader: &mut R) -> bool {
    let mut drained_any = false;
    let mut scratch = [0u8; IO_CHUNK_BYTES];
    loop {
        match reader.read(&mut scratch).await {
            Ok(0) => break,
            Ok(_) => drained_any = true,
            Err(_) => break,
        }
    }
    drained_any
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bounded_line_buffer_caps_overlong_lines_and_handles_crlf_and_non_utf8() {
        let mut lb = BoundedLineBuffer::new(8);
        let mut lines = Vec::new();

        lb.feed(b"hello\r\n", |l| lines.push(l.to_string()));
        lb.feed(b"0123456789abcdef\n", |l| lines.push(l.to_string()));
        lb.feed(b"part1_", |l| lines.push(l.to_string()));
        lb.feed(b"part2", |l| lines.push(l.to_string()));
        lb.finish(|l| lines.push(l.to_string()));

        assert_eq!(lines, vec!["hello", "01234567", "part1_pa"]);

        let mut utf8_lb = BoundedLineBuffer::new(4);
        let mut utf8_lines = Vec::new();
        utf8_lb.feed(&[0xf0, 0x9f, 0x92, 0x96, 0x21, b'\n'], |l| {
            utf8_lines.push(l.to_string())
        });
        assert_eq!(utf8_lines.len(), 1);
        assert!(utf8_lines[0].len() <= 4);
    }

    #[test]
    fn harden_ffmpeg_input_args_handles_single_multi_preexisting_and_edge_cases() {
        let mut single = vec!["-y".into(), "-i".into(), "in.mp4".into(), "out.mp4".into()];
        harden_ffmpeg_input_args(&mut single);
        assert_eq!(
            single,
            vec![
                "-y",
                "-protocol_whitelist",
                "file,pipe",
                "-i",
                "in.mp4",
                "out.mp4"
            ]
        );

        let mut multi = vec![
            "-i".into(),
            "v.mp4".into(),
            "-i".into(),
            "a.m4a".into(),
            "-c".into(),
            "copy".into(),
        ];
        harden_ffmpeg_input_args(&mut multi);
        harden_ffmpeg_input_args(&mut multi);
        assert_eq!(
            multi,
            vec![
                "-protocol_whitelist",
                "file,pipe",
                "-i",
                "v.mp4",
                "-protocol_whitelist",
                "file,pipe",
                "-i",
                "a.m4a",
                "-c",
                "copy",
            ]
        );

        let mut preexisting = vec![
            "-protocol_whitelist".into(),
            "file,pipe,lavfi".into(),
            "-f".into(),
            "lavfi".into(),
            "-i".into(),
            "nullsrc".into(),
        ];
        harden_ffmpeg_input_args(&mut preexisting);
        assert_eq!(
            preexisting,
            vec![
                "-protocol_whitelist",
                "file,pipe,lavfi",
                "-f",
                "lavfi",
                "-i",
                "nullsrc",
            ]
        );

        let mut no_input = vec!["-hide_banner".into(), "-encoders".into()];
        harden_ffmpeg_input_args(&mut no_input);
        assert_eq!(no_input, vec!["-hide_banner", "-encoders"]);

        let mut trailing_i = vec!["-i".into()];
        harden_ffmpeg_input_args(&mut trailing_i);
        assert_eq!(trailing_i, vec!["-protocol_whitelist", "file,pipe", "-i"]);
    }

    #[test]
    fn subprocess_limits_defaults_and_zero_fallback_behave_safely() {
        let probe = SubprocessLimits::default();
        assert_eq!(probe.timeout, Duration::from_secs(60));
        assert_eq!(probe.stderr_tail_lines, 30);

        let transcode = SubprocessLimits::for_transcode(Duration::ZERO);
        assert_eq!(transcode.timeout, Duration::from_secs(7200));
    }

    #[test]
    fn validate_local_media_input_path_rejects_schemes_control_chars_and_directories() {
        for bad in [
            "",
            "   ",
            "-i",
            " -evil.mp4",
            "--version.mp4",
            "file:///etc/passwd",
            "file:/etc/passwd",
            "http://127.0.0.1/test.mp4",
            "https://example.com/a.mp4",
            "pipe:0",
            "concat:/etc/passwd",
            "subfile,,start,0,end,100,,:/etc/passwd",
            "/tmp/bad\nfile.mp4",
            "/tmp/bad\0file.mp4",
        ] {
            assert!(
                validate_local_media_input_path(Path::new(bad)).is_err(),
                "expected rejection for '{bad}'"
            );
        }

        let dir = tempfile::tempdir().unwrap();
        assert!(validate_local_media_input_path(dir.path()).is_err());

        assert!(validate_local_media_input_path(Path::new("/nonexistent/local/in.mp4")).is_ok());
        assert!(validate_local_media_input_path(Path::new("./rel dir/12:30.mp4")).is_ok());
        assert!(validate_local_media_input_path(Path::new("12:30.mp4")).is_ok());
    }

    #[test]
    fn harden_user_media_input_args_adds_protocol_and_format_whitelists_idempotently() {
        let mut args = vec!["-y".into(), "-i".into(), "in.mp4".into(), "out.mp4".into()];
        harden_user_media_input_args(&mut args);
        harden_user_media_input_args(&mut args);
        assert_eq!(
            args,
            vec![
                "-y",
                "-protocol_whitelist",
                "file,pipe",
                "-format_whitelist",
                USER_MEDIA_FORMAT_WHITELIST,
                "-probesize",
                USER_MEDIA_PROBE_SIZE_BYTES,
                "-analyzeduration",
                USER_MEDIA_ANALYZE_DURATION_US,
                "-i",
                "in.mp4",
                "out.mp4",
            ]
        );
    }

    #[cfg(unix)]
    #[test]
    fn reject_symlink_and_unreadable_input_path() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("real.mp4");
        std::fs::write(&target, b"real").unwrap();
        let link = dir.path().join("link.mp4");
        std::os::unix::fs::symlink(&target, &link).unwrap();
        let err = validate_local_media_input_path(&link).unwrap_err();
        assert!(
            matches!(err, CoreError::Validation(_)),
            "expected symlink rejection, got: {err:?}"
        );

        let broken_link = dir.path().join("broken_link.mp4");
        std::os::unix::fs::symlink(dir.path().join("missing.mp4"), &broken_link).unwrap();
        assert!(validate_local_media_input_path(&broken_link).is_err());

        // Non-root processes cannot open mode-000 files; both validators must reject cleanly.
        if unsafe { libc::geteuid() } != 0 {
            use std::os::unix::fs::PermissionsExt;
            let secret = dir.path().join("unreadable.mp4");
            std::fs::write(&secret, b"secret").unwrap();
            std::fs::set_permissions(&secret, std::fs::Permissions::from_mode(0o000)).unwrap();
            let err_local = validate_local_media_input_path(&secret).unwrap_err();
            assert!(matches!(err_local, CoreError::Validation(_)));
            let err_existing = validate_existing_media_input_path(&secret).unwrap_err();
            assert!(matches!(err_existing, CoreError::Validation(_)));
            let _ = std::fs::set_permissions(&secret, std::fs::Permissions::from_mode(0o600));
        }
    }
}
