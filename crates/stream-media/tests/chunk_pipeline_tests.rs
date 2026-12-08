use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use stream_core::CoreError;
use stream_media::{
    collect_sorted_chunks_with, collect_valid_chunks_parallel, collect_valid_chunks_parallel_with,
};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

#[tokio::test]
async fn collect_valid_chunks_parallel_drops_empty_chunks_and_preserves_deterministic_order() {
    let chunks: Vec<PathBuf> = (0..20)
        .map(|i| PathBuf::from(format!("/tmp/chunks/chunk_{i:04}.mkv")))
        .collect();
    let empty_indices: HashSet<usize> = [3, 11, 18, 19].into_iter().collect();

    let active = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    let cancel = CancellationToken::new();

    let valid = collect_valid_chunks_parallel_with(
        chunks.clone(),
        4,
        &cancel,
        |path, _task_cancel| {
            let active = Arc::clone(&active);
            let peak = Arc::clone(&peak);
            let empty_indices = empty_indices.clone();
            async move {
                let current = active.fetch_add(1, Ordering::AcqRel) + 1;
                peak.fetch_max(current, Ordering::AcqRel);

                let idx: usize = path
                    .file_stem()
                    .and_then(|s| s.to_str())
                    .and_then(|s| s.strip_prefix("chunk_"))
                    .and_then(|s| s.parse().ok())
                    .unwrap();

                // Earlier chunks deliberately take longer so later chunks finish first.
                let delay_ms = (20 - idx) as u64 * 2;
                tokio::time::sleep(Duration::from_millis(delay_ms)).await;

                active.fetch_sub(1, Ordering::AcqRel);
                Ok(!empty_indices.contains(&idx))
            }
        },
    )
    .await
    .unwrap();

    let observed_peak = peak.load(Ordering::Acquire);
    assert!(
        observed_peak > 1 && observed_peak <= 4,
        "expected bounded concurrent probing in (1..=4), observed peak {observed_peak}"
    );

    let expected: Vec<PathBuf> = (0..20)
        .filter(|i| !empty_indices.contains(i))
        .map(|i| PathBuf::from(format!("/tmp/chunks/chunk_{i:04}.mkv")))
        .collect();
    assert_eq!(valid, expected);
}

#[tokio::test]
async fn collect_valid_chunks_parallel_cancels_in_flight_probes_and_propagates_errors() {
    // 1) Pre-cancelled token returns CoreError::Cancelled without invoking probes
    let pre_cancel = CancellationToken::new();
    pre_cancel.cancel();
    let invoked = Arc::new(AtomicUsize::new(0));
    let res_pre = collect_valid_chunks_parallel_with(
        vec![PathBuf::from("/tmp/chunk_0000.mkv")],
        2,
        &pre_cancel,
        |_, _| {
            let invoked = Arc::clone(&invoked);
            async move {
                invoked.fetch_add(1, Ordering::AcqRel);
                Ok(true)
            }
        },
    )
    .await;
    assert_eq!(res_pre, Err(CoreError::Cancelled));
    assert_eq!(invoked.load(Ordering::Acquire), 0);

    // 2) Mid-flight external cancellation stops in-flight probes cleanly
    let mid_cancel = CancellationToken::new();
    let started_notify = Arc::new(Notify::new());
    let sibling_cancelled = Arc::new(AtomicBool::new(false));
    let chunks: Vec<PathBuf> = (0..4)
        .map(|i| PathBuf::from(format!("/tmp/chunk_{i:04}.mkv")))
        .collect();

    let cancel_trigger = mid_cancel.clone();
    let started_wait = Arc::clone(&started_notify);
    tokio::spawn(async move {
        started_wait.notified().await;
        cancel_trigger.cancel();
    });

    let res_mid = collect_valid_chunks_parallel_with(chunks, 2, &mid_cancel, |_, task_cancel| {
        let started_notify = Arc::clone(&started_notify);
        let sibling_cancelled = Arc::clone(&sibling_cancelled);
        async move {
            started_notify.notify_one();
            task_cancel.cancelled().await;
            sibling_cancelled.store(true, Ordering::Release);
            Err(CoreError::Cancelled)
        }
    })
    .await;
    assert_eq!(res_mid, Err(CoreError::Cancelled));
    assert!(sibling_cancelled.load(Ordering::Acquire));

    // 3) First probe error cancels sibling probes and surfaces the error
    let err_cancel = CancellationToken::new();
    let err_sibling_cancelled = Arc::new(AtomicBool::new(false));
    let err_chunks = vec![
        PathBuf::from("/tmp/chunk_0000.mkv"),
        PathBuf::from("/tmp/chunk_0001.mkv"),
    ];
    let res_err =
        collect_valid_chunks_parallel_with(err_chunks, 2, &err_cancel, |path, task_cancel| {
            let err_sibling_cancelled = Arc::clone(&err_sibling_cancelled);
            async move {
                if path.ends_with("chunk_0000.mkv") {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                    Err(CoreError::Timeout("probe timed out".into()))
                } else {
                    task_cancel.cancelled().await;
                    err_sibling_cancelled.store(true, Ordering::Release);
                    Err(CoreError::Cancelled)
                }
            }
        })
        .await;
    assert!(
        matches!(res_err, Err(CoreError::Timeout(ref msg)) if msg.contains("timed out")),
        "expected Timeout error, got {res_err:?}"
    );
    assert!(err_sibling_cancelled.load(Ordering::Acquire));
}

#[tokio::test]
async fn collect_sorted_chunks_filters_non_chunks_zero_bytes_and_orders_by_index() {
    let dir = tempfile::tempdir().unwrap();
    let chunks_dir = dir.path();

    // Non-chunk files and 0-byte chunk file must be ignored before probing
    tokio::fs::write(chunks_dir.join("notes.txt"), b"ignore")
        .await
        .unwrap();
    tokio::fs::write(chunks_dir.join("chunk_0003.mkv"), b"")
        .await
        .unwrap();
    for idx in [10usize, 2, 0, 1, 12] {
        tokio::fs::write(
            chunks_dir.join(format!("chunk_{idx:04}.mkv")),
            b"non-empty-stub",
        )
        .await
        .unwrap();
    }

    let valid = collect_sorted_chunks_with(chunks_dir, 3, &CancellationToken::new(), |path, _| {
        async move {
            // Simulate trailing chunk_0012 having zero video packets
            let is_trailing_empty = path
                .file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n == "chunk_0012.mkv");
            Ok(!is_trailing_empty)
        }
    })
    .await
    .unwrap();

    let names: Vec<String> = valid
        .iter()
        .map(|p| p.file_name().unwrap().to_string_lossy().into_owned())
        .collect();
    assert_eq!(
        names,
        vec![
            "chunk_0000.mkv",
            "chunk_0001.mkv",
            "chunk_0002.mkv",
            "chunk_0010.mkv",
        ]
    );
}

#[tokio::test]
async fn collect_valid_chunks_parallel_handles_empty_input() {
    let res = collect_valid_chunks_parallel(
        Vec::new(),
        4,
        Duration::from_secs(5),
        &CancellationToken::new(),
    )
    .await
    .unwrap();
    assert!(res.is_empty());
}

#[tokio::test]
#[ignore = "requires ffmpeg/ffprobe installed locally"]
async fn live_ffprobe_collect_valid_chunks_parallel_drops_empty_trailing_chunk_in_order() {
    let dir = tempfile::tempdir().unwrap();
    let chunk0 = dir.path().join("chunk_0000.mkv");
    let chunk1 = dir.path().join("chunk_0001.mkv");
    let chunk2_corrupt = dir.path().join("chunk_0002.mkv");

    for (idx, out) in [&chunk0, &chunk1].iter().enumerate() {
        let status = tokio::process::Command::new("ffmpeg")
            .args([
                "-y",
                "-f",
                "lavfi",
                "-i",
                "testsrc2=duration=1:size=320x180:rate=24",
                "-c:v",
                "libx264",
                "-preset",
                "ultrafast",
            ])
            .arg(out)
            .output()
            .await
            .unwrap();
        assert!(
            status.status.success(),
            "ffmpeg fixture {idx} failed: {}",
            String::from_utf8_lossy(&status.stderr)
        );
    }
    // Trailing zero-packet / corrupt non-empty chunk file
    tokio::fs::write(&chunk2_corrupt, b"not-a-valid-mkv-stream")
        .await
        .unwrap();

    let valid = collect_valid_chunks_parallel(
        vec![chunk0.clone(), chunk1.clone(), chunk2_corrupt],
        3,
        Duration::from_secs(10),
        &CancellationToken::new(),
    )
    .await
    .unwrap();

    assert_eq!(valid, vec![chunk0, chunk1]);
}
