use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};

use reqwest::header::{ACCEPT_RANGES, CACHE_CONTROL, CONTENT_RANGE, CONTENT_TYPE, LOCATION, RANGE};
use reqwest::{Client, StatusCode};
use serde_json::{json, Value};
use stream_core::{new_id, AppConfig, ServerMode, StorageBackendKind};
use stream_server::build_runtime;
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

fn generate_synthetic_mp4(output_path: &Path) {
    let output = Command::new("ffmpeg")
        .args([
            "-y",
            "-f",
            "lavfi",
            "-i",
            "testsrc2=size=1280x720:rate=30:duration=4",
            "-f",
            "lavfi",
            "-i",
            "sine=frequency=440:sample_rate=48000:duration=4",
            "-c:v",
            "libx264",
            "-pix_fmt",
            "yuv420p",
            "-c:a",
            "aac",
        ])
        .arg(output_path)
        .output()
        .expect("failed to invoke ffmpeg to generate synthetic test input");

    assert!(
        output.status.success(),
        "ffmpeg synthetic video generation failed (status: {:?}):\n{}",
        output.status.code(),
        String::from_utf8_lossy(&output.stderr)
    );
}

fn dir_has_any_files(dir: &Path) -> bool {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return false;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_file() {
            return true;
        }
        if path.is_dir() && dir_has_any_files(&path) {
            return true;
        }
    }
    false
}

#[tokio::test]
#[ignore = "requires ffmpeg on PATH"]
async fn e2e_tus_upload_transcode_cmaf_range_stream_and_delete() {
    let temp_dir = TempDir::new().expect("create temp dir");
    let source_path = temp_dir.path().join("synthetic_720p.mp4");
    generate_synthetic_mp4(&source_path);
    let source_bytes = std::fs::read(&source_path).expect("read synthetic mp4");
    let total_len = source_bytes.len();
    assert!(total_len > 1024, "synthetic mp4 unexpectedly small");

    let storage_root = temp_dir.path().join("storage");
    let db_path = temp_dir.path().join("stream.db");
    let staging_dir = temp_dir.path().join("tmp");

    let mut cfg = AppConfig::default();
    cfg.server.host = "127.0.0.1".to_string();
    cfg.server.mode = ServerMode::All;
    cfg.storage.backend = StorageBackendKind::Local;
    cfg.storage.local_root = storage_root.to_string_lossy().into_owned();
    cfg.database.url = format!("sqlite://{}?mode=rwc", db_path.display());
    cfg.transcoder.raw_staging_dir = staging_dir.to_string_lossy().into_owned();

    let web_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../web");
    assert!(
        web_dir.join("index.html").is_file(),
        "expected web dashboard at {}",
        web_dir.display()
    );

    let runtime = build_runtime(cfg, Some(web_dir))
        .await
        .expect("build stream-server runtime");

    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind ephemeral 127.0.0.1:0 listener");
    let addr = listener.local_addr().expect("read local listener address");
    let base_url = format!("http://{addr}");

    let shutdown = CancellationToken::new();
    let worker_shutdown = shutdown.clone();
    let orchestrator = runtime.orchestrator.clone();
    let worker_id = format!("e2e-worker-{}", new_id());
    let worker_handle = tokio::spawn(async move {
        orchestrator
            .run_worker_loop(worker_id, worker_shutdown)
            .await;
    });

    let server_shutdown = shutdown.clone();
    let router = runtime.router;
    let server_handle = tokio::spawn(async move {
        axum::serve(listener, router)
            .with_graceful_shutdown(server_shutdown.cancelled_owned())
            .await
            .expect("HTTP server exited cleanly");
    });

    let client = Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .expect("build reqwest client");

    // 3. Verify GET / serves dashboard HTML containing hls.js and GET /healthz reports ffmpeg_available == true.
    let index_res = client
        .get(format!("{base_url}/"))
        .send()
        .await
        .expect("GET /");
    assert_eq!(index_res.status(), StatusCode::OK);
    let index_html = index_res.text().await.expect("read index HTML");
    assert!(
        index_html.contains("hls.js"),
        "expected dashboard HTML to reference hls.js"
    );

    let health_res = client
        .get(format!("{base_url}/healthz"))
        .send()
        .await
        .expect("GET /healthz");
    assert_eq!(health_res.status(), StatusCode::OK);
    let health_json: Value = health_res.json().await.expect("parse /healthz JSON");
    assert_eq!(health_json["status"], "ok");
    assert_eq!(health_json["ffmpeg_available"], true);
    assert_eq!(health_json["ffprobe_available"], true);

    // 4. Create video via tus POST /v1/videos and upload in 2 PATCH chunks.
    let create_res = client
        .post(format!("{base_url}/v1/videos"))
        .header("Tus-Resumable", "1.0.0")
        .header("Upload-Length", total_len.to_string())
        .json(&json!({
            "title": "E2E Synthetic 720p",
            "filename": "synthetic_720p.mp4"
        }))
        .send()
        .await
        .expect("POST /v1/videos");
    assert_eq!(create_res.status(), StatusCode::CREATED);
    assert_eq!(
        create_res
            .headers()
            .get("tus-resumable")
            .and_then(|v| v.to_str().ok()),
        Some("1.0.0")
    );
    let location = create_res
        .headers()
        .get(LOCATION)
        .and_then(|v| v.to_str().ok())
        .expect("Location header on 201 Created")
        .to_string();

    let created_json: Value = create_res.json().await.expect("parse create response");
    let video_id = created_json["video_id"]
        .as_str()
        .expect("video_id string")
        .to_string();
    let upload_url = created_json["upload_url"]
        .as_str()
        .expect("upload_url string")
        .to_string();
    assert_eq!(location, upload_url);

    let mid = total_len / 2;
    let chunk1 = source_bytes[..mid].to_vec();
    let chunk2 = source_bytes[mid..].to_vec();

    let patch1 = client
        .patch(format!("{base_url}{upload_url}"))
        .header("Tus-Resumable", "1.0.0")
        .header("Upload-Offset", "0")
        .header(CONTENT_TYPE, "application/offset+octet-stream")
        .body(chunk1)
        .send()
        .await
        .expect("PATCH chunk 1");
    assert_eq!(patch1.status(), StatusCode::NO_CONTENT);
    assert_eq!(
        patch1
            .headers()
            .get("upload-offset")
            .and_then(|v| v.to_str().ok()),
        Some(mid.to_string().as_str())
    );

    let patch2 = client
        .patch(format!("{base_url}{upload_url}"))
        .header("Tus-Resumable", "1.0.0")
        .header("Upload-Offset", mid.to_string())
        .header(CONTENT_TYPE, "application/offset+octet-stream")
        .body(chunk2)
        .send()
        .await
        .expect("PATCH chunk 2");
    assert_eq!(patch2.status(), StatusCode::NO_CONTENT);
    assert_eq!(
        patch2
            .headers()
            .get("upload-offset")
            .and_then(|v| v.to_str().ok()),
        Some(total_len.to_string().as_str())
    );

    // Check master.m3u8 right after upload: typically 202 Accepted while queued/processing,
    // or 200 OK if hardware acceleration finished before this request landed.
    let early_master = client
        .get(format!("{base_url}/streams/{video_id}/master.m3u8"))
        .send()
        .await
        .expect("early GET master.m3u8");
    let early_status = early_master.status();
    assert!(
        early_status == StatusCode::ACCEPTED || early_status == StatusCode::OK,
        "expected 202 Accepted or 200 OK before/after transcode, got {early_status}"
    );
    if early_status == StatusCode::ACCEPTED {
        let early_body: Value = early_master.json().await.expect("parse 202 body");
        assert_eq!(early_body["video_id"], video_id);
        let s = early_body["status"].as_str().unwrap_or("");
        assert!(
            matches!(s, "queued" | "processing"),
            "expected queued or processing in 202 payload, got '{s}'"
        );
    }

    // 5. Poll GET /v1/videos/{id} until status == "ready".
    let deadline = Instant::now() + Duration::from_secs(120);
    let ready_video: Value = loop {
        let res = client
            .get(format!("{base_url}/v1/videos/{video_id}"))
            .send()
            .await
            .expect("poll GET /v1/videos/{id}");
        assert_eq!(res.status(), StatusCode::OK);
        let body: Value = res.json().await.expect("parse video status JSON");
        match body["status"].as_str() {
            Some("ready") => break body,
            Some("failed") => {
                panic!(
                    "video processing failed unexpectedly: {}",
                    body["error_message"]
                );
            }
            Some(other) => {
                assert!(
                    Instant::now() < deadline,
                    "timed out waiting for video '{video_id}' to become ready (last status: '{other}')"
                );
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
            None => panic!("missing status field in /v1/videos/{video_id} response: {body}"),
        }
    };
    assert_eq!(ready_video["source_width"], 1280);
    assert_eq!(ready_video["source_height"], 720);

    // Verify master.m3u8 contains 720p, 480p, 360p and NOT 1080p (no-upscale).
    let master_res = client
        .get(format!("{base_url}/streams/{video_id}/master.m3u8"))
        .send()
        .await
        .expect("GET master.m3u8");
    assert_eq!(master_res.status(), StatusCode::OK);
    let master_text = master_res.text().await.expect("read master.m3u8");
    assert!(master_text.contains("720p"), "master.m3u8:\n{master_text}");
    assert!(master_text.contains("480p"), "master.m3u8:\n{master_text}");
    assert!(master_text.contains("360p"), "master.m3u8:\n{master_text}");
    assert!(
        !master_text.contains("1080p"),
        "master.m3u8 must not upscale 720p source to 1080p:\n{master_text}"
    );

    // 6. Verify ?profiles=360p filters to 360p only and ?profiles=1080p returns 400 Bad Request.
    let filtered_res = client
        .get(format!(
            "{base_url}/streams/{video_id}/master.m3u8?profiles=360p"
        ))
        .send()
        .await
        .expect("GET master.m3u8?profiles=360p");
    assert_eq!(filtered_res.status(), StatusCode::OK);
    let filtered_text = filtered_res.text().await.expect("read filtered master");
    assert!(
        filtered_text.contains("360p"),
        "filtered master missing 360p:\n{filtered_text}"
    );
    assert!(
        !filtered_text.contains("480p") && !filtered_text.contains("720p"),
        "filtered master should only include 360p:\n{filtered_text}"
    );

    let invalid_filter_res = client
        .get(format!(
            "{base_url}/streams/{video_id}/master.m3u8?profiles=1080p"
        ))
        .send()
        .await
        .expect("GET master.m3u8?profiles=1080p");
    assert_eq!(invalid_filter_res.status(), StatusCode::BAD_REQUEST);

    // 7. Verify poster thumbnail endpoint returns non-empty JPEG.
    let poster_res = client
        .get(format!("{base_url}/streams/{video_id}/poster.jpg"))
        .send()
        .await
        .expect("GET poster.jpg");
    assert_eq!(poster_res.status(), StatusCode::OK);
    assert_eq!(
        poster_res
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok()),
        Some("image/jpeg")
    );
    let poster_bytes = poster_res.bytes().await.expect("read poster.jpg bytes");
    assert!(!poster_bytes.is_empty(), "poster.jpg must not be empty");
    assert!(
        poster_bytes.starts_with(&[0xFF, 0xD8]),
        "poster.jpg must begin with JPEG SOI marker"
    );

    // 8. Parse v_360p/playlist.m3u8, test Range 206 + immutable Cache-Control, and validate init + first .m4s via ffprobe.
    let playlist_res = client
        .get(format!(
            "{base_url}/streams/{video_id}/v_360p/playlist.m3u8"
        ))
        .send()
        .await
        .expect("GET v_360p/playlist.m3u8");
    assert_eq!(playlist_res.status(), StatusCode::OK);
    let playlist_text = playlist_res
        .text()
        .await
        .expect("read v_360p/playlist.m3u8");
    let first_seg = playlist_text
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty() && !line.starts_with('#') && line.ends_with(".m4s"))
        .expect("expected at least one .m4s segment in v_360p/playlist.m3u8")
        .to_string();

    let init_res = client
        .get(format!("{base_url}/streams/{video_id}/v_360p/init.mp4"))
        .send()
        .await
        .expect("GET v_360p/init.mp4");
    assert_eq!(init_res.status(), StatusCode::OK);
    assert_eq!(
        init_res
            .headers()
            .get(CACHE_CONTROL)
            .and_then(|v| v.to_str().ok()),
        Some("public, max-age=31536000, immutable")
    );
    let init_bytes = init_res.bytes().await.expect("read init.mp4 bytes");
    assert!(!init_bytes.is_empty(), "init.mp4 must not be empty");

    let range_res = client
        .get(format!("{base_url}/streams/{video_id}/v_360p/{first_seg}"))
        .header(RANGE, "bytes=0-511")
        .send()
        .await
        .expect("GET range on first .m4s segment");
    assert_eq!(range_res.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(
        range_res
            .headers()
            .get(ACCEPT_RANGES)
            .and_then(|v| v.to_str().ok()),
        Some("bytes")
    );
    let content_range = range_res
        .headers()
        .get(CONTENT_RANGE)
        .and_then(|v| v.to_str().ok())
        .expect("Content-Range header on 206");
    assert!(
        content_range.starts_with("bytes 0-511/"),
        "unexpected Content-Range: {content_range}"
    );
    assert_eq!(
        range_res
            .headers()
            .get(CACHE_CONTROL)
            .and_then(|v| v.to_str().ok()),
        Some("public, max-age=31536000, immutable")
    );
    let partial_bytes = range_res.bytes().await.expect("read 206 partial bytes");
    assert_eq!(partial_bytes.len(), 512);

    let full_seg_res = client
        .get(format!("{base_url}/streams/{video_id}/v_360p/{first_seg}"))
        .send()
        .await
        .expect("GET full first .m4s segment");
    assert_eq!(full_seg_res.status(), StatusCode::OK);
    let full_seg_bytes = full_seg_res.bytes().await.expect("read full .m4s bytes");
    assert_eq!(&full_seg_bytes[..512], partial_bytes.as_ref());

    let combined_path = temp_dir.path().join("combined_360p.mp4");
    let mut combined = Vec::with_capacity(init_bytes.len() + full_seg_bytes.len());
    combined.extend_from_slice(&init_bytes);
    combined.extend_from_slice(&full_seg_bytes);
    std::fs::write(&combined_path, &combined).expect("write combined_360p.mp4");

    let ffprobe_out = Command::new("ffprobe")
        .args(["-v", "error", "-print_format", "json", "-show_streams"])
        .arg(&combined_path)
        .output()
        .expect("invoke ffprobe on combined init + segment");
    assert!(
        ffprobe_out.status.success(),
        "ffprobe failed on combined init + segment:\n{}",
        String::from_utf8_lossy(&ffprobe_out.stderr)
    );
    let probe_json: Value =
        serde_json::from_slice(&ffprobe_out.stdout).expect("parse ffprobe JSON");
    let streams = probe_json["streams"]
        .as_array()
        .expect("ffprobe streams array");
    let video_stream = streams
        .iter()
        .find(|s| s["codec_type"].as_str() == Some("video"))
        .expect("video stream in combined 360p CMAF segment");
    assert_eq!(video_stream["width"], 640);
    assert_eq!(video_stream["height"], 360);
    assert_eq!(video_stream["codec_name"], "h264");

    // 9. DELETE /v1/videos/{id} -> 204, subsequent requests return 404, storage files purged.
    let del_res = client
        .delete(format!("{base_url}/v1/videos/{video_id}"))
        .send()
        .await
        .expect("DELETE /v1/videos/{id}");
    assert_eq!(del_res.status(), StatusCode::NO_CONTENT);

    let after_del_master = client
        .get(format!("{base_url}/streams/{video_id}/master.m3u8"))
        .send()
        .await
        .expect("GET master.m3u8 after delete");
    assert_eq!(after_del_master.status(), StatusCode::NOT_FOUND);

    let after_del_meta = client
        .get(format!("{base_url}/v1/videos/{video_id}"))
        .send()
        .await
        .expect("GET /v1/videos/{id} after delete");
    assert_eq!(after_del_meta.status(), StatusCode::NOT_FOUND);

    let video_storage_dir = storage_root.join("videos").join(&video_id);
    assert!(
        !dir_has_any_files(&video_storage_dir),
        "expected storage files under {} to be removed after DELETE",
        video_storage_dir.display()
    );

    // 10. Gracefully shut down the server via CancellationToken.
    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(10), async {
        server_handle.await.expect("join server task");
        worker_handle.await.expect("join worker task");
    })
    .await
    .expect("graceful shutdown timed out");
}
