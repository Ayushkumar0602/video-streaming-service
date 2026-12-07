//! Sandboxed subprocess runner with process-group isolation, `killpg` cleanup,
//! bounded stdout/stderr capture, wall-clock timeouts, and FFmpeg protocol whitelisting.

use std::collections::VecDeque;
use std::process::{ExitStatus, Stdio};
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

/// Inserts `["-protocol_whitelist", "file,pipe"]` before every `-i` input argument
/// unless `-protocol_whitelist` is already configured for that input.
pub fn harden_ffmpeg_input_args(args: &mut Vec<String>) {
    harden_ffmpeg_input_args_with_whitelist(args, FILE_PIPE_PROTOCOL_WHITELIST);
}

/// Inserts `["-protocol_whitelist", whitelist]` before every `-i` input argument
/// unless `-protocol_whitelist` is already present in that input's option slice.
pub fn harden_ffmpeg_input_args_with_whitelist(args: &mut Vec<String>, whitelist: &str) {
    let mut idx = 0usize;
    let mut segment_start = 0usize;

    while idx < args.len() {
        if args[idx] == "-i" {
            let has_whitelist = args[segment_start..idx]
                .iter()
                .any(|arg| arg == "-protocol_whitelist");
            if !has_whitelist {
                args.insert(idx, whitelist.to_string());
                args.insert(idx, "-protocol_whitelist".to_string());
                idx += 2;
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
    cmd.process_group(0);

    let mut child = cmd
        .spawn()
        .map_err(|err| CoreError::Media(format!("failed to spawn subprocess: {err}")))?;
    let child_pid = child.id();
    let mut pg_guard = KillProcessGroupOnDrop::new(child_pid);

    let stdout_stream = child.stdout.take();
    let stderr_stream = child.stderr.take();

    let mut stdout_task = AbortOnDrop::new(tokio::spawn(async move {
        match stdout_stream {
            Some(stream) => read_bounded_stdout(stream, limits.max_stdout_bytes, on_stdout_line).await,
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
            kill_process_group_and_reap(child_pid, &mut child).await;
            pg_guard.disarm();
            Err(CoreError::Cancelled)
        }
        WaitOutcome::TimedOut => {
            drop(stdout_task);
            drop(stderr_task);
            kill_process_group_and_reap(child_pid, &mut child).await;
            pg_guard.disarm();
            Err(CoreError::Timeout(format!(
                "subprocess exceeded timeout of {}ms",
                timeout_duration.as_millis()
            )))
        }
        WaitOutcome::Completed(status_res, (stdout, stdout_truncated), (stderr_tail, stderr_truncated)) => {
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
                unsafe {
                    libc::killpg(pgid, libc::SIGKILL);
                }
            }
        }
    }
    #[cfg(not(unix))]
    let _ = child_pid;
}

struct KillProcessGroupOnDrop {
    child_pid: Option<u32>,
}

impl KillProcessGroupOnDrop {
    fn new(child_pid: Option<u32>) -> Self {
        Self { child_pid }
    }

    fn disarm(&mut self) {
        self.child_pid = None;
    }
}

impl Drop for KillProcessGroupOnDrop {
    fn drop(&mut self) {
        if self.child_pid.is_some() {
            kill_process_group(self.child_pid.take());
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
}

impl BoundedLineBuffer {
    fn new(max_line_bytes: usize) -> Self {
        Self {
            max_line_bytes,
            buf: Vec::new(),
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
                    out.extend_from_slice(slice);
                    if let (Some(lb), Some(cb)) = (line_buf.as_mut(), on_stdout_line.as_deref_mut())
                    {
                        lb.feed(slice, cb);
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
    let mut tail = VecDeque::with_capacity(max_tail_lines.min(128));

    if max_bytes > 0 && max_tail_lines > 0 {
        let mut limited = (&mut reader).take(max_bytes as u64);
        let mut line_buf = BoundedLineBuffer::new(MAX_LINE_BYTES);
        let mut chunk = [0u8; IO_CHUNK_BYTES];

        loop {
            match limited.read(&mut chunk).await {
                Ok(0) => break,
                Ok(n) => {
                    line_buf.feed(&chunk[..n], |line| push_tail(&mut tail, max_tail_lines, line));
                }
                Err(_) => break,
            }
        }
        line_buf.finish(|line| push_tail(&mut tail, max_tail_lines, line));
    } else if max_bytes > 0 {
        let mut limited = (&mut reader).take(max_bytes as u64);
        let _ = drain_to_eof(&mut limited).await;
    }

    let truncated = drain_to_eof(&mut reader).await;
    (tail.into_iter().collect(), truncated)
}

fn push_tail(tail: &mut VecDeque<String>, max_tail_lines: usize, line: &str) {
    if max_tail_lines == 0 {
        return;
    }
    if tail.len() == max_tail_lines {
        tail.pop_front();
    }
    tail.push_back(line.to_string());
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
            vec!["-y", "-protocol_whitelist", "file,pipe", "-i", "in.mp4", "out.mp4"]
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
}
