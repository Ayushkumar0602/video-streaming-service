use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use base64::Engine as _;
use chrono::Utc;
use stream_core::{
    built_in_profiles, AudioCodec, Codec, CoreError, CoreResult, EncryptionSpec, ManifestMode,
    MediaInspector, MediaProbe, PackageArtifacts, PackageRequest, Packager, PackagerMode,
    PackagingLayout, ProgressSink, Rendition, StagingDiskProbe, StorageKeys, TranscodeArtifacts,
    TranscodeEngine, TranscodeRequest, WorkerCapabilities, WorkerCompletionReport,
    WorkerEncryptionSpec, WorkerHeartbeatRequest, WorkerHeartbeatResponse, WorkerHeartbeatStatus,
    WorkerJobManifest, WorkerPresignedUploadTarget, WorkerTranscodeOptions,
};
use stream_worker::{
    HttpObjectTransfer, HttpWorkerControlClient, MediaPipelineRunner, MediaRunnerConfig,
    PresignedUploadTarget, WorkerControlClient, WorkerTransferAdapter,
};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

#[derive(Default)]
struct MockHttpObjectStore {
    source_bytes: Vec<u8>,
    uploads: Mutex<HashMap<String, Vec<u8>>>,
    upload_order: Mutex<Vec<String>>,
}

async fn spawn_mock_http_store(
    source_bytes: Vec<u8>,
) -> (
    String,
    Arc<MockHttpObjectStore>,
    tokio::task::JoinHandle<()>,
) {
    let store = Arc::new(MockHttpObjectStore {
        source_bytes,
        uploads: Mutex::new(HashMap::new()),
        upload_order: Mutex::new(Vec::new()),
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base_url = format!("http://{addr}");

    let server_store = Arc::clone(&store);
    let handle = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let st = Arc::clone(&server_store);
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut tmp = [0u8; 4096];
                let header_end;
                loop {
                    let n = match stream.read(&mut tmp).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => n,
                    };
                    buf.extend_from_slice(&tmp[..n]);
                    if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        header_end = pos + 4;
                        break;
                    }
                }
                let header_str = String::from_utf8_lossy(&buf[..header_end]).into_owned();
                let mut lines = header_str.lines();
                let req_line = lines.next().unwrap_or("");
                let mut parts = req_line.split_whitespace();
                let method = parts.next().unwrap_or("").to_string();
                let raw_path = parts.next().unwrap_or("");
                let path = raw_path.split('?').next().unwrap_or(raw_path).to_string();
                let content_len: usize = lines
                    .find_map(|l| {
                        let (k, v) = l.split_once(':')?;
                        if k.trim().eq_ignore_ascii_case("content-length") {
                            v.trim().parse().ok()
                        } else {
                            None
                        }
                    })
                    .unwrap_or(0);
                while buf.len() < header_end + content_len {
                    let n = match stream.read(&mut tmp).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => n,
                    };
                    buf.extend_from_slice(&tmp[..n]);
                }
                let body = buf[header_end..header_end + content_len].to_vec();

                if method == "GET" && path.starts_with("/source/") {
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        st.source_bytes.len()
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                    let _ = stream.write_all(&st.source_bytes).await;
                } else if method == "PUT" && path.starts_with("/upload/") {
                    let key = path.trim_start_matches("/upload/").to_string();
                    st.uploads.lock().unwrap().insert(key.clone(), body);
                    st.upload_order.lock().unwrap().push(key);
                    let resp = "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
                    let _ = stream.write_all(resp.as_bytes()).await;
                } else {
                    let resp = "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
                    let _ = stream.write_all(resp.as_bytes()).await;
                }
            });
        }
    });

    (base_url, store, handle)
}

struct InMemoryMockControlClient {
    base_url: String,
    cancel_on_heartbeat: bool,
    presigned_keys: Mutex<Vec<Vec<String>>>,
    progress_events: Mutex<Vec<(u8, String)>>,
    heartbeats: Mutex<Vec<WorkerHeartbeatRequest>>,
    completions: Mutex<Vec<(String, WorkerCompletionReport)>>,
    failures: Mutex<Vec<(String, String, bool)>>,
}

impl InMemoryMockControlClient {
    fn new(base_url: String, cancel_on_heartbeat: bool) -> Self {
        Self {
            base_url,
            cancel_on_heartbeat,
            presigned_keys: Mutex::new(Vec::new()),
            progress_events: Mutex::new(Vec::new()),
            heartbeats: Mutex::new(Vec::new()),
            completions: Mutex::new(Vec::new()),
            failures: Mutex::new(Vec::new()),
        }
    }
}

#[async_trait]
impl WorkerControlClient for InMemoryMockControlClient {
    async fn claim_next(&self, _cap: &WorkerCapabilities) -> CoreResult<Option<WorkerJobManifest>> {
        Ok(None)
    }

    async fn claim_by_id(
        &self,
        _job_id: &str,
        _cap: &WorkerCapabilities,
    ) -> CoreResult<Option<WorkerJobManifest>> {
        Ok(None)
    }

    async fn heartbeat(
        &self,
        _job_id: &str,
        req: &WorkerHeartbeatRequest,
    ) -> CoreResult<WorkerHeartbeatResponse> {
        self.heartbeats.lock().unwrap().push(req.clone());
        Ok(WorkerHeartbeatResponse {
            status: if self.cancel_on_heartbeat {
                WorkerHeartbeatStatus::Cancel
            } else {
                WorkerHeartbeatStatus::Continue
            },
            lease_expires_at: Some(Utc::now() + chrono::Duration::seconds(60)),
        })
    }

    async fn presign_uploads(
        &self,
        _job_id: &str,
        keys: &[String],
    ) -> CoreResult<Vec<PresignedUploadTarget>> {
        self.presigned_keys.lock().unwrap().push(keys.to_vec());
        Ok(keys
            .iter()
            .map(|k| WorkerPresignedUploadTarget {
                key: k.clone(),
                put_url: format!("{}/upload/{k}?sig=secret-sig", self.base_url),
                headers: HashMap::from([("x-worker-upload".to_string(), "1".to_string())]),
            })
            .collect())
    }

    async fn report_progress(&self, _job_id: &str, pct: u8, stage: &str) -> CoreResult<()> {
        self.progress_events
            .lock()
            .unwrap()
            .push((pct, stage.to_string()));
        Ok(())
    }

    async fn complete(&self, job_id: &str, report: &WorkerCompletionReport) -> CoreResult<()> {
        self.completions
            .lock()
            .unwrap()
            .push((job_id.to_string(), report.clone()));
        Ok(())
    }

    async fn fail(&self, job_id: &str, err: &str, retryable: bool) -> CoreResult<()> {
        self.failures
            .lock()
            .unwrap()
            .push((job_id.to_string(), err.to_string(), retryable));
        Ok(())
    }
}

struct SyntheticInspector;

#[async_trait]
impl MediaInspector for SyntheticInspector {
    async fn probe(&self, _input_path: &Path) -> CoreResult<MediaProbe> {
        Ok(MediaProbe {
            width: 1280,
            height: 720,
            rotation_deg: 0,
            display_width: 1280,
            display_height: 720,
            fps: 30.0,
            duration_secs: 10.0,
            has_audio: true,
            video_codec: "h264".into(),
            audio_codec: Some("aac".into()),
        })
    }
}

struct SyntheticTranscoder {
    fail_with: Option<String>,
    wait_cancel_notify: Option<Arc<Notify>>,
}

#[async_trait]
impl TranscodeEngine for SyntheticTranscoder {
    async fn transcode(
        &self,
        req: TranscodeRequest,
        progress: ProgressSink,
        cancel: CancellationToken,
    ) -> CoreResult<TranscodeArtifacts> {
        if let Some(ref notify) = self.wait_cancel_notify {
            notify.notify_one();
            cancel.cancelled().await;
            return Err(CoreError::Cancelled);
        }
        if let Some(ref msg) = self.fail_with {
            return Err(CoreError::Media(msg.clone()));
        }

        tokio::fs::create_dir_all(&req.output_dir)
            .await
            .map_err(|e| CoreError::Media(e.to_string()))?;
        progress(50);
        progress(100);

        let poster_path = req.output_dir.join("poster.jpg");
        let sprite_path = req.output_dir.join("storyboard.jpg");
        let vtt_path = req.output_dir.join("storyboard.vtt");
        tokio::fs::write(&poster_path, b"poster-bytes")
            .await
            .unwrap();
        tokio::fs::write(&sprite_path, b"sprite-bytes")
            .await
            .unwrap();
        tokio::fs::write(&vtt_path, b"WEBVTT\n")
            .await
            .unwrap();

        let mut tracks = Vec::new();
        for p in &req.profiles {
            let track_path = req.output_dir.join(format!("{}.mp4", p.name));
            tokio::fs::write(&track_path, b"encoded-track")
                .await
                .unwrap();
            tracks.push(stream_core::EncodedTrack {
                profile_name: p.name.clone(),
                codec: Codec::H264,
                audio_codec: Some(AudioCodec::Aac),
                width: p.max_width,
                height: p.max_height,
                fps: Some(30.0),
                bitrate_kbps: p.maxrate_kbps,
                audio_kbps: Some(p.audio_kbps),
                file_path: track_path,
                size_bytes: Some(13),
            });
        }

        Ok(TranscodeArtifacts {
            tracks,
            poster_path: Some(poster_path),
            storyboard_sprite_path: Some(sprite_path),
            storyboard_vtt_path: Some(vtt_path),
        })
    }
}

struct CapturingPackager {
    captured_encryption: Mutex<Vec<Option<EncryptionSpec>>>,
}

#[async_trait]
impl Packager for CapturingPackager {
    async fn package(
        &self,
        req: PackageRequest,
        _cancel: CancellationToken,
    ) -> CoreResult<PackageArtifacts> {
        self.captured_encryption
            .lock()
            .unwrap()
            .push(req.encryption.clone());
        tokio::fs::create_dir_all(&req.output_dir).await.unwrap();
        tokio::fs::write(req.output_dir.join("master.m3u8"), b"#EXTM3U\n")
            .await
            .unwrap();

        let mut renditions = Vec::new();
        for t in &req.tracks {
            let dir = req.output_dir.join(format!("v_{}", t.profile_name));
            tokio::fs::create_dir_all(&dir).await.unwrap();
            tokio::fs::write(dir.join("init.mp4"), b"init").await.unwrap();
            tokio::fs::write(dir.join("seg_00001.m4s"), b"seg")
                .await
                .unwrap();
            tokio::fs::write(dir.join("prog_index.m3u8"), b"#EXTM3U\n")
                .await
                .unwrap();
            let playlist_key =
                StorageKeys::cmaf_file(&req.video_id, &format!("v_{}/prog_index.m3u8", t.profile_name))?;
            renditions.push(Rendition {
                id: format!("ren_{}", t.profile_name),
                video_id: req.video_id.clone(),
                profile_name: t.profile_name.clone(),
                codec: t.codec,
                audio_codec: t.audio_codec,
                width: t.width,
                height: t.height,
                bitrate_kbps: t.bitrate_kbps,
                audio_kbps: t.audio_kbps,
                playlist_key,
                size_bytes: Some(7),
                created_at: Utc::now(),
            });
        }

        Ok(PackageArtifacts {
            output_dir: req.output_dir,
            hls_master_rel_path: "master.m3u8".into(),
            dash_manifest_rel_path: None,
            has_dash: false,
            renditions,
        })
    }
}

fn synthetic_manifest(base_url: &str, with_aes128: bool) -> WorkerJobManifest {
    let raw_key: [u8; 16] = [
        0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee,
        0xff,
    ];
    let profiles: Vec<_> = built_in_profiles()
        .into_iter()
        .filter(|p| p.name == "360p" || p.name == "720p")
        .collect();
    WorkerJobManifest {
        job_id: "job_runner_1".into(),
        video_id: "vid_runner_1".into(),
        tenant_id: Some("tenant-a".into()),
        storage_location: "s3".into(),
        source_key: "videos/vid_runner_1/raw/source.mp4".into(),
        source_ext: "mp4".into(),
        source_get_url: Some(format!("{base_url}/source/vid_runner_1.mp4?X-Amz-Signature=topsecret")),
        source_size_bytes: Some(12),
        attempt: 1,
        max_attempts: 3,
        lease_token: "lease-secret-token-xyz".into(),
        lease_expires_at: Some(Utc::now() + chrono::Duration::seconds(60)),
        lease_secs: 60,
        delete_raw_after_ready: false,
        transcode: WorkerTranscodeOptions {
            profiles,
            remux_if_compatible: false,
            encode_preset: "veryfast".into(),
            ffmpeg_threads: 2,
            segment_duration_secs: 4,
            gop_size: 96,
            keyframe_interval_secs: 2,
            packaging_layout: PackagingLayout::MultiSegment,
            manifest_mode: ManifestMode::Vod,
            packager: PackagerMode::Auto,
            chunk_split_min_duration_secs: 0,
            chunk_segment_secs: 20,
            chunk_max_parallel: 2,
            probe_timeout_secs: 30,
            transcode_timeout_secs: 120,
        },
        encryption: if with_aes128 {
            Some(WorkerEncryptionSpec {
                mode: "aes128".into(),
                key_b64: Some(BASE64_STANDARD.encode(raw_key)),
                key_hex: None,
                iv_hex: Some("11223344556677889900aabbccddeeff".into()),
                key_uri: Some("/streams/vid_runner_1/encryption.key".into()),
                key_id: Some("k-vid_runner_1".into()),
            })
        } else {
            None
        },
        job_kind: "full".into(),
        callbacks: None,
        max_video_duration_secs: None,
        max_source_pixels: None,
    }
}

#[tokio::test]
async fn media_pipeline_runner_executes_job_via_http_and_control_client_without_db_or_master_key() {
    let (base_url, http_store, server_handle) = spawn_mock_http_store(b"raw-mp4-data".to_vec()).await;
    let control = Arc::new(InMemoryMockControlClient::new(base_url.clone(), false));
    let packager = Arc::new(CapturingPackager {
        captured_encryption: Mutex::new(Vec::new()),
    });
    let tmp = TempDir::new().unwrap();
    let staging_dir = tmp.path().join("staging");

    let cfg = MediaRunnerConfig {
        worker_id: "ext-worker-1".into(),
        raw_staging_dir: staging_dir.clone(),
        heartbeat_interval: Some(Duration::from_millis(20)),
        ..Default::default()
    };

    let runner = MediaPipelineRunner::new(
        Arc::clone(&control) as Arc<dyn WorkerControlClient>,
        Arc::new(SyntheticInspector),
        Arc::new(SyntheticTranscoder {
            fail_with: None,
            wait_cancel_notify: None,
        }),
        Arc::clone(&packager) as Arc<dyn Packager>,
        cfg,
    );

    let report = runner
        .execute_manifest(synthetic_manifest(&base_url, true), CancellationToken::new())
        .await
        .unwrap();

    // Presign + HTTP uploads verified
    let presign_calls = control.presigned_keys.lock().unwrap();
    assert_eq!(presign_calls.len(), 1);
    assert!(presign_calls[0].contains(&"videos/vid_runner_1/cmaf/master.m3u8".to_string()));
    assert!(presign_calls[0].contains(&"videos/vid_runner_1/thumbnails/poster.jpg".to_string()));
    assert!(presign_calls[0].contains(&"videos/vid_runner_1/thumbnails/storyboard.vtt".to_string()));

    let upload_order = http_store.upload_order.lock().unwrap();
    let master_pos = upload_order
        .iter()
        .position(|k| k == "videos/vid_runner_1/cmaf/master.m3u8")
        .unwrap();
    let prog_pos = upload_order
        .iter()
        .position(|k| k == "videos/vid_runner_1/cmaf/v_360p/prog_index.m3u8")
        .unwrap();
    let seg_pos = upload_order
        .iter()
        .position(|k| k == "videos/vid_runner_1/cmaf/v_360p/seg_00001.m4s")
        .unwrap();
    assert!(seg_pos < prog_pos);
    assert!(prog_pos < master_pos);

    // AES-128 derived key passed cleanly without STREAM_MASTER_KEY
    let captured_enc = packager.captured_encryption.lock().unwrap();
    let enc = captured_enc[0].as_ref().unwrap();
    assert_eq!(enc.scheme, "aes-128");
    assert_eq!(enc.key_hex.as_deref(), Some("00112233445566778899aabbccddeeff"));
    assert_eq!(
        enc.license_url.as_deref(),
        Some("/streams/vid_runner_1/encryption.key")
    );

    // Progress + completion assertions
    let progress = control.progress_events.lock().unwrap();
    assert!(progress.iter().any(|(_, s)| s == "downloading_source"));
    assert!(progress.iter().any(|(_, s)| s == "probing"));
    assert!(progress.iter().any(|(_, s)| s == "transcoding"));
    assert!(progress.iter().any(|(_, s)| s == "packaging"));
    assert!(progress.iter().any(|(_, s)| s == "uploading_artifacts"));

    let completions = control.completions.lock().unwrap();
    assert_eq!(completions.len(), 1);
    assert_eq!(completions[0].0, "job_runner_1");
    assert_eq!(completions[0].1.renditions.len(), 2);
    assert_eq!(completions[0].1.encryption_mode, "aes128");
    assert_eq!(
        completions[0].1.poster_key.as_deref(),
        Some("videos/vid_runner_1/thumbnails/poster.jpg")
    );
    assert_eq!(
        completions[0].1.storyboard_key.as_deref(),
        Some("videos/vid_runner_1/thumbnails/storyboard.vtt")
    );
    for stage in ["download", "probe", "transcode", "package", "upload"] {
        assert!(
            report.stage_timings_ms.contains_key(stage),
            "missing timing for {stage}"
        );
        assert!(completions[0].1.stage_timings_ms.contains_key(stage));
    }

    // Staging directory cleaned up
    if staging_dir.exists() {
        let remaining: Vec<_> = std::fs::read_dir(&staging_dir).unwrap().collect();
        assert!(remaining.is_empty(), "staging dir not empty: {remaining:?}");
    }

    server_handle.abort();
}

#[tokio::test]
async fn media_pipeline_runner_cancels_on_heartbeat_cancel_response() {
    let (base_url, _http_store, server_handle) = spawn_mock_http_store(b"raw-mp4-data".to_vec()).await;
    let control = Arc::new(InMemoryMockControlClient::new(base_url.clone(), true));
    let notify = Arc::new(Notify::new());
    let tmp = TempDir::new().unwrap();

    let cfg = MediaRunnerConfig {
        raw_staging_dir: tmp.path().join("staging"),
        heartbeat_interval: Some(Duration::from_millis(15)),
        ..Default::default()
    };

    let runner = MediaPipelineRunner::new(
        Arc::clone(&control) as Arc<dyn WorkerControlClient>,
        Arc::new(SyntheticInspector),
        Arc::new(SyntheticTranscoder {
            fail_with: None,
            wait_cancel_notify: Some(Arc::clone(&notify)),
        }),
        Arc::new(CapturingPackager {
            captured_encryption: Mutex::new(Vec::new()),
        }),
        cfg,
    );

    let err = runner
        .execute_manifest(synthetic_manifest(&base_url, false), CancellationToken::new())
        .await
        .unwrap_err();
    assert!(matches!(err, CoreError::Cancelled), "unexpected err: {err}");
    assert!(control.completions.lock().unwrap().is_empty());
    assert!(!control.heartbeats.lock().unwrap().is_empty());

    server_handle.abort();
}

#[tokio::test]
async fn media_pipeline_runner_reports_failure_on_transcode_error() {
    let (base_url, _http_store, server_handle) = spawn_mock_http_store(b"raw-mp4-data".to_vec()).await;
    let control = Arc::new(InMemoryMockControlClient::new(base_url.clone(), false));
    let tmp = TempDir::new().unwrap();

    let cfg = MediaRunnerConfig {
        raw_staging_dir: tmp.path().join("staging"),
        ..Default::default()
    };

    let runner = MediaPipelineRunner::new(
        Arc::clone(&control) as Arc<dyn WorkerControlClient>,
        Arc::new(SyntheticInspector),
        Arc::new(SyntheticTranscoder {
            fail_with: Some("simulated ffmpeg crash".into()),
            wait_cancel_notify: None,
        }),
        Arc::new(CapturingPackager {
            captured_encryption: Mutex::new(Vec::new()),
        }),
        cfg,
    );

    let err = runner
        .execute_manifest(synthetic_manifest(&base_url, false), CancellationToken::new())
        .await
        .unwrap_err();
    assert!(matches!(err, CoreError::Media(_)));
    assert!(control.completions.lock().unwrap().is_empty());
    let failures = control.failures.lock().unwrap();
    assert_eq!(failures.len(), 1);
    assert_eq!(failures[0].0, "job_runner_1");
    assert!(failures[0].1.contains("simulated ffmpeg crash"));

    server_handle.abort();
}

#[test]
fn worker_dtos_redact_secrets_in_debug_and_support_forward_compat_serde() {
    let manifest = synthetic_manifest("https://example.invalid", true);
    let debug_manifest = format!("{manifest:?}");
    assert!(!debug_manifest.contains("lease-secret-token-xyz"));
    assert!(!debug_manifest.contains("topsecret"));
    assert!(debug_manifest.contains("[redacted]"));

    let enc_dbg = format!("{:?}", manifest.encryption.as_ref().unwrap());
    assert!(!enc_dbg.contains("ABEiM0RVZneImaq7zN3u/w=="));
    assert!(enc_dbg.contains("[redacted]"));

    let target = WorkerPresignedUploadTarget {
        key: "videos/v1/cmaf/master.m3u8".into(),
        put_url: "https://r2.invalid/put?X-Amz-Signature=supersecret".into(),
        headers: HashMap::new(),
    };
    let target_dbg = format!("{target:?}");
    assert!(!target_dbg.contains("supersecret"));
    assert!(target_dbg.contains("[redacted]"));

    let hb_req = WorkerHeartbeatRequest {
        worker_id: "w1".into(),
        hostname: "h1".into(),
        worker_mode: "worker".into(),
        executor_kind: "embedded".into(),
        accel: "auto".into(),
        active_jobs: 1,
        max_concurrent_jobs: 2,
        free_staging_bytes: 100,
        total_staging_bytes: 200,
        lease_secs: 60,
        lease_token: Some("lease-secret-abc".into()),
    };
    let hb_dbg = format!("{hb_req:?}");
    assert!(!hb_dbg.contains("lease-secret-abc"));

    // Forward-compat serde with minimal JSON
    let minimal_manifest: WorkerJobManifest = serde_json::from_str(
        r#"{"job_id":"j1","video_id":"v1","source_key":"k","lease_token":"lt"}"#,
    )
    .unwrap();
    assert_eq!(minimal_manifest.job_kind, "full");
    assert_eq!(minimal_manifest.attempt, 1);
}

#[tokio::test]
async fn http_object_transfer_streams_large_file_upload_with_content_length() {
    let (base_url, http_store, server_handle) = spawn_mock_http_store(Vec::new()).await;
    let tmp = TempDir::new().unwrap();
    let payload: Vec<u8> = (0..192 * 1024).map(|i| (i % 251) as u8).collect();
    let src_path = tmp.path().join("segment.m4s");
    tokio::fs::write(&src_path, &payload).await.unwrap();

    let transfer = HttpObjectTransfer::default();
    let manifest = synthetic_manifest(&base_url, false);
    let target = PresignedUploadTarget {
        key: "videos/vid_runner_1/cmaf/v_720p/seg_00001.m4s".into(),
        put_url: format!("{base_url}/upload/videos/vid_runner_1/cmaf/v_720p/seg_00001.m4s"),
        headers: HashMap::new(),
    };

    transfer
        .upload_file(&manifest, &target, &src_path, &CancellationToken::new())
        .await
        .unwrap();

    let uploaded = http_store
        .uploads
        .lock()
        .unwrap()
        .get("videos/vid_runner_1/cmaf/v_720p/seg_00001.m4s")
        .cloned()
        .unwrap();
    assert_eq!(uploaded.len(), payload.len());
    assert_eq!(uploaded, payload);

    server_handle.abort();
}

#[tokio::test]
async fn execute_by_id_sends_real_worker_capabilities_over_http_control_client() {
    struct StubProbe;
    impl StagingDiskProbe for StubProbe {
        fn free_bytes(&self, _path: &Path) -> CoreResult<u64> {
            Ok(42_000_000_000)
        }
        fn total_bytes(&self, _path: &Path) -> CoreResult<u64> {
            Ok(100_000_000_000)
        }
    }

    let captured_claim_bodies: Arc<Mutex<Vec<serde_json::Value>>> =
        Arc::new(Mutex::new(Vec::new()));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base_url = format!("http://{addr}");

    let server_bodies = Arc::clone(&captured_claim_bodies);
    let server_handle = tokio::spawn(async move {
        let Ok((mut stream, _)) = listener.accept().await else {
            return;
        };
        let mut buf = Vec::new();
        let mut tmp = [0u8; 4096];
        let header_end;
        loop {
            let n = match stream.read(&mut tmp).await {
                Ok(0) | Err(_) => return,
                Ok(n) => n,
            };
            buf.extend_from_slice(&tmp[..n]);
            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                header_end = pos + 4;
                break;
            }
        }
        let header_str = String::from_utf8_lossy(&buf[..header_end]).into_owned();
        let content_len: usize = header_str
            .lines()
            .find_map(|l| {
                let (k, v) = l.split_once(':')?;
                if k.trim().eq_ignore_ascii_case("content-length") {
                    v.trim().parse().ok()
                } else {
                    None
                }
            })
            .unwrap_or(0);
        while buf.len() < header_end + content_len {
            let n = match stream.read(&mut tmp).await {
                Ok(0) | Err(_) => return,
                Ok(n) => n,
            };
            buf.extend_from_slice(&tmp[..n]);
        }
        let body_json: serde_json::Value =
            serde_json::from_slice(&buf[header_end..header_end + content_len]).unwrap();
        server_bodies.lock().unwrap().push(body_json);
        let resp = "HTTP/1.1 204 No Content\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
        let _ = stream.write_all(resp.as_bytes()).await;
    });

    let tmp = TempDir::new().unwrap();
    let control = Arc::new(
        HttpWorkerControlClient::new(base_url, Some("worker-secret-token".into()))
            .unwrap()
            .with_worker_id("remote-once-1"),
    );
    let cfg = MediaRunnerConfig {
        worker_id: "remote-once-1".into(),
        hostname: "k8s-pod-9".into(),
        worker_mode: "worker-once".into(),
        executor_kind: "worker-once".into(),
        raw_staging_dir: tmp.path().join("staging"),
        max_concurrent_jobs: 1,
        ..Default::default()
    };

    let runner = MediaPipelineRunner::new(
        control,
        Arc::new(SyntheticInspector),
        Arc::new(SyntheticTranscoder {
            fail_with: None,
            wait_cancel_notify: None,
        }),
        Arc::new(CapturingPackager {
            captured_encryption: Mutex::new(Vec::new()),
        }),
        cfg,
    )
    .with_disk_probe(Arc::new(StubProbe));

    let executed = runner
        .execute_by_id("job_by_id_cap", CancellationToken::new())
        .await
        .unwrap();
    assert!(!executed);

    let bodies = captured_claim_bodies.lock().unwrap();
    assert_eq!(bodies.len(), 1);
    let cap = &bodies[0];
    assert_eq!(cap["job_id"], "job_by_id_cap");
    assert_eq!(cap["worker_id"], "remote-once-1");
    assert_eq!(cap["hostname"], "k8s-pod-9");
    assert_eq!(cap["worker_mode"], "worker-once");
    assert_eq!(cap["executor_kind"], "worker-once");
    assert_eq!(cap["max_concurrent_jobs"], 1);
    assert_eq!(cap["free_staging_bytes"], 42_000_000_000u64);
    assert_eq!(cap["total_staging_bytes"], 100_000_000_000u64);

    server_handle.abort();
}

#[tokio::test]
async fn media_pipeline_runner_rejects_oversized_duration_and_pixels_post_probe_with_quota_exceeded()
{
    let (base_url, _http_store, server_handle) = spawn_mock_http_store(b"raw-mp4-data".to_vec()).await;

    // 1. Duration exceeds max_video_duration_secs -> fails non-retryably before transcode
    let control_dur = Arc::new(InMemoryMockControlClient::new(base_url.clone(), false));
    let tmp = TempDir::new().unwrap();
    let cfg = MediaRunnerConfig {
        raw_staging_dir: tmp.path().join("staging"),
        ..Default::default()
    };
    let runner_dur = MediaPipelineRunner::new(
        Arc::clone(&control_dur) as Arc<dyn WorkerControlClient>,
        Arc::new(SyntheticInspector), // duration=6.0s, 1280x720 (921_600 px)
        Arc::new(SyntheticTranscoder {
            fail_with: Some("transcoder must not run when quota exceeded".into()),
            wait_cancel_notify: None,
        }),
        Arc::new(CapturingPackager {
            captured_encryption: Mutex::new(Vec::new()),
        }),
        cfg.clone(),
    );

    let mut manifest_dur = synthetic_manifest(&base_url, false);
    manifest_dur.max_video_duration_secs = Some(5);
    let err_dur = runner_dur
        .execute_manifest(manifest_dur, CancellationToken::new())
        .await
        .unwrap_err();
    assert!(
        matches!(err_dur, CoreError::QuotaExceeded(_)),
        "expected QuotaExceeded, got {err_dur:?}"
    );
    {
        let fails_dur = control_dur.failures.lock().unwrap();
        assert_eq!(fails_dur.len(), 1);
        assert!(!fails_dur[0].2, "quota_exceeded failure must not be retryable");
    }

    // 2. Resolution exceeds max_source_pixels -> fails non-retryably before transcode
    let control_px = Arc::new(InMemoryMockControlClient::new(base_url.clone(), false));
    let runner_px = MediaPipelineRunner::new(
        Arc::clone(&control_px) as Arc<dyn WorkerControlClient>,
        Arc::new(SyntheticInspector),
        Arc::new(SyntheticTranscoder {
            fail_with: Some("transcoder must not run when quota exceeded".into()),
            wait_cancel_notify: None,
        }),
        Arc::new(CapturingPackager {
            captured_encryption: Mutex::new(Vec::new()),
        }),
        cfg,
    );

    let mut manifest_px = synthetic_manifest(&base_url, false);
    manifest_px.max_source_pixels = Some(640 * 360);
    let err_px = runner_px
        .execute_manifest(manifest_px, CancellationToken::new())
        .await
        .unwrap_err();
    assert!(
        matches!(err_px, CoreError::QuotaExceeded(_)),
        "expected QuotaExceeded, got {err_px:?}"
    );
    let fails_px = control_px.failures.lock().unwrap();
    assert_eq!(fails_px.len(), 1);
    assert!(!fails_px[0].2, "quota_exceeded failure must not be retryable");

    server_handle.abort();
}
