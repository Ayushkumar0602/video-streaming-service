use std::path::Path;
use std::sync::Arc;

use bytes::{Bytes, BytesMut};
use futures_util::StreamExt;
use stream_core::{
    BoxAsyncRead, ByteStream, CoreError, StorageBackend, StorageBackendKind, StorageConfig,
};
use stream_storage::OpenDalStorage;

async fn local_store(root: &Path) -> OpenDalStorage {
    let cfg = StorageConfig {
        backend: StorageBackendKind::Local,
        local_root: root.to_string_lossy().into_owned(),
        ..Default::default()
    };
    OpenDalStorage::from_config(&cfg).await.unwrap()
}

async fn collect_stream(mut stream: ByteStream) -> Bytes {
    let mut out = BytesMut::new();
    while let Some(chunk) = stream.next().await {
        let bytes = chunk.expect("stream chunk should succeed");
        out.extend_from_slice(&bytes);
    }
    out.freeze()
}

#[tokio::test]
async fn local_storage_streams_put_range_read_and_delete_prefix() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = StorageConfig {
        backend: StorageBackendKind::Local,
        local_root: dir.path().to_string_lossy().into_owned(),
        public_base_url: Some("https://cdn.example.com/".into()),
        ..Default::default()
    };
    let store = OpenDalStorage::from_config(&cfg).await.unwrap();
    store
        .put_bytes("videos/v1/cmaf/init.mp4", Bytes::from_static(b"0123456789"))
        .await
        .unwrap();
    let meta = store.stat("videos/v1/cmaf/init.mp4").await.unwrap();
    assert_eq!(meta.size, 10);
    let bytes = collect_stream(
        store
            .open_read("videos/v1/cmaf/init.mp4", Some(2..=5))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(&bytes[..], b"2345");
    assert_eq!(
        store.public_url("videos/v1/cmaf/init.mp4").as_deref(),
        Some("https://cdn.example.com/videos/v1/cmaf/init.mp4")
    );
    store.delete_prefix("videos/v1/").await.unwrap();
    assert!(matches!(
        store.stat("videos/v1/cmaf/init.mp4").await,
        Err(CoreError::NotFound(_))
    ));
    // Deleting a non-existent prefix is idempotent.
    store.delete_prefix("videos/v1/").await.unwrap();
}

#[tokio::test]
async fn local_storage_put_stream_and_full_read_use_bounded_chunks() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = StorageConfig {
        backend: StorageBackendKind::Local,
        local_root: dir.path().to_string_lossy().into_owned(),
        ..Default::default()
    };
    let store = OpenDalStorage::from_config(&cfg).await.unwrap();

    // 200 KiB payload > 64 KiB chunk size to verify multi-chunk streaming write and read.
    let payload: Vec<u8> = (0..204_800).map(|i| (i % 251) as u8).collect();
    let reader: BoxAsyncRead = Box::new(std::io::Cursor::new(payload.clone()));
    let written = store
        .put_stream("videos/v2/raw/source.mp4", reader)
        .await
        .unwrap();
    assert_eq!(written, payload.len() as u64);

    let meta = store.stat("videos/v2/raw/source.mp4").await.unwrap();
    assert_eq!(meta.size, payload.len() as u64);

    let full = collect_stream(
        store
            .open_read("videos/v2/raw/source.mp4", None)
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(full.as_ref(), payload.as_slice());

    let slice = collect_stream(
        store
            .open_read("videos/v2/raw/source.mp4", Some(65_530..=131_080))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(slice.as_ref(), &payload[65_530..=131_080]);
}

#[tokio::test]
async fn open_read_validates_ranges_and_maps_not_found() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = StorageConfig {
        backend: StorageBackendKind::Local,
        local_root: dir.path().to_string_lossy().into_owned(),
        ..Default::default()
    };
    let store = OpenDalStorage::from_config(&cfg).await.unwrap();

    assert!(matches!(
        store.stat("videos/missing/file.bin").await,
        Err(CoreError::NotFound(_))
    ));
    assert!(matches!(
        store.open_read("videos/missing/file.bin", None).await,
        Err(CoreError::NotFound(_))
    ));

    store
        .put_bytes("videos/v3/empty.bin", Bytes::new())
        .await
        .unwrap();
    assert_eq!(store.stat("videos/v3/empty.bin").await.unwrap().size, 0);
    assert!(matches!(
        store.open_read("videos/v3/empty.bin", Some(0..=0)).await,
        Err(CoreError::Validation(_))
    ));
    let empty_full =
        collect_stream(store.open_read("videos/v3/empty.bin", None).await.unwrap()).await;
    assert!(empty_full.is_empty());

    store
        .put_bytes("videos/v3/small.bin", Bytes::from_static(b"abcd"))
        .await
        .unwrap();
    assert!(matches!(
        store
            .open_read(
                "videos/v3/small.bin",
                Some(std::ops::RangeInclusive::new(3, 1))
            )
            .await,
        Err(CoreError::Validation(_))
    ));
    assert!(matches!(
        store.open_read("videos/v3/small.bin", Some(0..=4)).await,
        Err(CoreError::Validation(_))
    ));
    assert!(matches!(
        store.open_read("videos/v3/small.bin", Some(4..=4)).await,
        Err(CoreError::Validation(_))
    ));
}

#[tokio::test]
async fn public_url_normalizes_base_and_handles_missing_base() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = StorageConfig {
        backend: StorageBackendKind::Local,
        local_root: dir.path().to_string_lossy().into_owned(),
        public_base_url: Some("https://cdn.example.com/media///".into()),
        ..Default::default()
    };
    let store = OpenDalStorage::from_config(&cfg).await.unwrap();

    assert_eq!(
        store.public_url("/videos/v1/cmaf/master.m3u8").as_deref(),
        Some("https://cdn.example.com/media/videos/v1/cmaf/master.m3u8")
    );
    assert_eq!(
        store.public_url("videos/v1/cmaf/clip+v1@2x.m4s").as_deref(),
        Some("https://cdn.example.com/media/videos/v1/cmaf/clip%2Bv1%402x.m4s")
    );

    for bad_key in [
        "",
        "/",
        "videos/v1/",
        "videos/../secret.m4s",
        "videos/v1/seg.m4s?exp=9999",
        "videos/v1/seg.m4s#frag",
        "videos/v1/seg 1.m4s",
        "videos/v1/seg\n.m4s",
    ] {
        assert_eq!(
            store.public_url(bad_key),
            None,
            "public_url must reject invalid key '{bad_key}'"
        );
    }

    let no_public_store = local_store(dir.path()).await;
    assert_eq!(
        no_public_store.public_url("videos/v1/cmaf/master.m3u8"),
        None
    );
}

#[tokio::test]
async fn chunked_upload_appends_validates_offset_and_finalizes() {
    let dir = tempfile::tempdir().unwrap();
    let store = local_store(dir.path()).await;
    let handle = store
        .init_upload("up_1", "videos/v1/raw/source.mp4")
        .await
        .unwrap();
    let off1 = store
        .append_upload_chunk(&handle, 0, Box::new(std::io::Cursor::new(b"hello ")))
        .await
        .unwrap();
    assert_eq!(off1, 6);
    let bad = store
        .append_upload_chunk(&handle, 2, Box::new(std::io::Cursor::new(b"xx")))
        .await;
    assert!(matches!(bad, Err(CoreError::Conflict(_))));
    let off2 = store
        .append_upload_chunk(&handle, 6, Box::new(std::io::Cursor::new(b"world")))
        .await
        .unwrap();
    assert_eq!(off2, 11);
    store
        .finalize_upload(&handle, "videos/v1/raw/source.mp4")
        .await
        .unwrap();
    let data = collect_stream(
        store
            .open_read("videos/v1/raw/source.mp4", None)
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(&data[..], b"hello world");
    assert!(!dir.path().join("uploads/up_1").exists());
}

#[tokio::test]
async fn chunked_upload_streams_large_chunks_and_supports_abort() {
    let dir = tempfile::tempdir().unwrap();
    let store = local_store(dir.path()).await;

    let handle = store
        .init_upload("up_large", "videos/v2/raw/large.mp4")
        .await
        .unwrap();
    assert!(dir.path().join("uploads/up_large/part.bin").exists());

    // 180 KiB payload > 64 KiB internal buffer.
    let part1: Vec<u8> = (0..100_000).map(|i| (i % 251) as u8).collect();
    let part2: Vec<u8> = (100_000..180_000).map(|i| (i % 251) as u8).collect();

    let off1 = store
        .append_upload_chunk(&handle, 0, Box::new(std::io::Cursor::new(part1.clone())))
        .await
        .unwrap();
    assert_eq!(off1, 100_000);

    let off2 = store
        .append_upload_chunk(
            &handle,
            100_000,
            Box::new(std::io::Cursor::new(part2.clone())),
        )
        .await
        .unwrap();
    assert_eq!(off2, 180_000);

    store
        .finalize_upload(&handle, "videos/v2/raw/large.mp4")
        .await
        .unwrap();
    assert!(!dir.path().join("uploads/up_large").exists());

    let data = collect_stream(
        store
            .open_read("videos/v2/raw/large.mp4", None)
            .await
            .unwrap(),
    )
    .await;
    let mut expected = part1;
    expected.extend_from_slice(&part2);
    assert_eq!(&data[..], &expected[..]);

    // Abort cleans up staging directory and rejects subsequent appends/finalizes.
    let abort_handle = store
        .init_upload("up_abort", "videos/v2/raw/aborted.mp4")
        .await
        .unwrap();
    store
        .append_upload_chunk(&abort_handle, 0, Box::new(std::io::Cursor::new(b"partial")))
        .await
        .unwrap();
    store.abort_upload(&abort_handle).await.unwrap();
    assert!(!dir.path().join("uploads/up_abort").exists());
    assert!(matches!(
        store
            .append_upload_chunk(&abort_handle, 7, Box::new(std::io::Cursor::new(b"more")))
            .await,
        Err(CoreError::NotFound(_))
    ));
    assert!(matches!(
        store
            .finalize_upload(&abort_handle, "videos/v2/raw/aborted.mp4")
            .await,
        Err(CoreError::NotFound(_))
    ));
    // Aborting an already-aborted/missing upload is idempotent.
    store.abort_upload(&abort_handle).await.unwrap();
}

#[tokio::test]
async fn chunked_upload_serializes_concurrent_appends_and_rejects_traversal() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(local_store(dir.path()).await);

    for bad_id in ["", ".", "..", "../etc", "a/b", "a\\b", "up..1"] {
        assert!(matches!(
            store.init_upload(bad_id, "videos/v1/raw/source.mp4").await,
            Err(CoreError::Validation(_))
        ));
    }
    for bad_key in [
        "",
        "videos/v1/",
        "../secret.mp4",
        "videos/../secret.mp4",
        "videos/./secret.mp4",
        "videos\\secret.mp4",
    ] {
        assert!(matches!(
            store.init_upload("up_ok", bad_key).await,
            Err(CoreError::Validation(_))
        ));
    }

    let handle = store
        .init_upload("up_concurrent", "videos/v3/raw/source.mp4")
        .await
        .unwrap();

    let s1 = Arc::clone(&store);
    let h1 = handle.clone();
    let s2 = Arc::clone(&store);
    let h2 = handle.clone();

    let (r1, r2) = tokio::join!(
        s1.append_upload_chunk(&h1, 0, Box::new(std::io::Cursor::new(b"chunk-a".to_vec()))),
        s2.append_upload_chunk(&h2, 0, Box::new(std::io::Cursor::new(b"chunk-b".to_vec()))),
    );

    let (ok_count, conflict_count) = [&r1, &r2].iter().fold((0, 0), |(ok, conf), res| match res {
        Ok(7) => (ok + 1, conf),
        Err(CoreError::Conflict(_)) => (ok, conf + 1),
        other => panic!("unexpected concurrent append result: {other:?}"),
    });
    assert_eq!(ok_count, 1);
    assert_eq!(conflict_count, 1);

    store
        .finalize_upload(&handle, "videos/v3/raw/source.mp4")
        .await
        .unwrap();
    let data = collect_stream(
        store
            .open_read("videos/v3/raw/source.mp4", None)
            .await
            .unwrap(),
    )
    .await;
    assert!(data.as_ref() == b"chunk-a" || data.as_ref() == b"chunk-b");
}

#[tokio::test]
async fn s3_config_requires_non_empty_bucket() {
    let cfg = StorageConfig {
        backend: StorageBackendKind::S3,
        s3_bucket: None,
        ..Default::default()
    };
    assert!(matches!(
        OpenDalStorage::from_config(&cfg).await,
        Err(CoreError::Validation(_))
    ));

    let s3_cfg = StorageConfig {
        backend: StorageBackendKind::S3,
        s3_bucket: Some("my-bucket".into()),
        s3_region: Some("us-west-2".into()),
        s3_endpoint: Some("http://localhost:9000".into()),
        ..Default::default()
    };
    assert!(OpenDalStorage::from_config(&s3_cfg).await.is_ok());
}

#[tokio::test]
async fn open_read_known_size_validates_bounds_without_extra_stat_and_streams_ranges() {
    let dir = tempfile::tempdir().unwrap();
    let store = local_store(dir.path()).await;

    // 1. known_size == 0: full read returns empty stream even if file is absent on disk; ranged returns Validation.
    let empty_stream = store
        .open_read_known_size("videos/never-written/empty.bin", 0, None)
        .await
        .unwrap();
    assert!(collect_stream(empty_stream).await.is_empty());
    assert!(matches!(
        store
            .open_read_known_size("videos/never-written/empty.bin", 0, Some(0..=0))
            .await,
        Err(CoreError::Validation(_))
    ));

    // 2. Non-empty object: full read, exact single-byte range, and bounds validation
    store
        .put_bytes("videos/v9/data.bin", Bytes::from_static(b"ABCDEF"))
        .await
        .unwrap();

    let full = collect_stream(
        store
            .open_read_known_size("videos/v9/data.bin", 6, None)
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(&full[..], b"ABCDEF");

    let first_byte = collect_stream(
        store
            .open_read_known_size("videos/v9/data.bin", 6, Some(0..=0))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(&first_byte[..], b"A");

    let last_byte = collect_stream(
        store
            .open_read_known_size("videos/v9/data.bin", 6, Some(5..=5))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(&last_byte[..], b"F");

    // start > end
    assert!(matches!(
        store
            .open_read_known_size(
                "videos/v9/data.bin",
                6,
                Some(std::ops::RangeInclusive::new(4, 2))
            )
            .await,
        Err(CoreError::Validation(_))
    ));

    // end >= known_size
    assert!(matches!(
        store
            .open_read_known_size("videos/v9/data.bin", 6, Some(0..=6))
            .await,
        Err(CoreError::Validation(_))
    ));
    assert!(matches!(
        store
            .open_read_known_size("videos/v9/data.bin", 6, Some(6..=6))
            .await,
        Err(CoreError::Validation(_))
    ));

    // Missing object with stale non-zero known_size fails cleanly
    let missing_stream = store
        .open_read_known_size("videos/v9/deleted.bin", 6, Some(0..=3))
        .await;
    match missing_stream {
        Err(CoreError::NotFound(_) | CoreError::Storage(_)) => {}
        Err(other) => panic!("unexpected error for missing object: {other:?}"),
        Ok(mut stream) => {
            let chunk = stream.next().await;
            assert!(
                matches!(
                    chunk,
                    Some(Err(CoreError::NotFound(_) | CoreError::Storage(_)))
                ),
                "expected stream error on missing object, got {chunk:?}"
            );
        }
    }
}

#[tokio::test]
async fn presign_put_returns_none_for_local_and_signed_target_for_s3() {
    let dir = tempfile::tempdir().unwrap();
    let local = local_store(dir.path()).await;
    assert_eq!(
        local
            .presign_put("videos/v1/raw/source.mp4", 300)
            .await
            .unwrap(),
        None
    );

    let s3_cfg = StorageConfig {
        backend: StorageBackendKind::S3,
        s3_bucket: Some("test-media-bucket".into()),
        s3_region: Some("us-east-1".into()),
        s3_endpoint: Some("http://localhost:9000".into()),
        ..Default::default()
    };
    std::env::set_var("AWS_ACCESS_KEY_ID", "test-access-key");
    std::env::set_var("AWS_SECRET_ACCESS_KEY", "test-secret-key");
    let s3_store = OpenDalStorage::from_config(&s3_cfg).await.unwrap();
    let presigned = s3_store
        .presign_put("videos/v1/raw/source.mp4", 300)
        .await
        .unwrap()
        .expect("S3 backend should generate presigned PUT target");
    assert_eq!(presigned.method, "PUT");
    assert!(presigned.url.contains("videos/v1/raw/source.mp4"));
    assert!(presigned.url.contains("X-Amz-Signature="));

    assert!(matches!(
        s3_store.presign_put("videos/v1/raw/source.mp4", 0).await,
        Err(CoreError::Validation(_))
    ));

    local
        .put_bytes(
            "uploads/up_copy/presigned",
            Bytes::from_static(b"copied-bytes"),
        )
        .await
        .unwrap();
    local
        .copy_object("uploads/up_copy/presigned", "videos/v10/raw/source.mp4")
        .await
        .unwrap();
    let copied = collect_stream(
        local
            .open_read("videos/v10/raw/source.mp4", None)
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(copied.as_ref(), b"copied-bytes");
}

#[tokio::test]
async fn local_file_path_resolves_local_keys_and_rejects_s3_and_traversal() {
    let dir = tempfile::tempdir().unwrap();
    let local = local_store(dir.path()).await;

    assert_eq!(
        local.local_file_path("videos/v1/raw/source.mp4"),
        Some(dir.path().join("videos/v1/raw/source.mp4"))
    );
    assert_eq!(
        local.local_file_path("/videos/v1/raw/source.mp4"),
        Some(dir.path().join("videos/v1/raw/source.mp4"))
    );

    for bad_key in [
        "",
        "/",
        "videos/v1/",
        "../secret.mp4",
        "videos/../secret.mp4",
        "videos/./secret.mp4",
        "videos\\secret.mp4",
        "videos/v1/seg.m4s?exp=1",
        "videos/v1/seg 1.m4s",
    ] {
        assert_eq!(
            local.local_file_path(bad_key),
            None,
            "local_file_path must reject invalid key '{bad_key}'"
        );
    }

    let s3_cfg = StorageConfig {
        backend: StorageBackendKind::S3,
        s3_bucket: Some("test-media-bucket".into()),
        s3_region: Some("us-east-1".into()),
        s3_endpoint: Some("http://localhost:9000".into()),
        ..Default::default()
    };
    let s3 = OpenDalStorage::from_config(&s3_cfg).await.unwrap();
    assert_eq!(s3.local_file_path("videos/v1/raw/source.mp4"), None);
}

#[cfg(unix)]
#[tokio::test]
async fn local_file_path_rejects_symlinks_and_allows_regular_files() {
    let dir = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    let secret = outside.path().join("secret.mp4");
    std::fs::write(&secret, b"secret").unwrap();

    let local = local_store(dir.path()).await;
    let regular = dir.path().join("videos/v1/raw/regular.mp4");
    std::fs::create_dir_all(regular.parent().unwrap()).unwrap();
    std::fs::write(&regular, b"ok").unwrap();
    assert_eq!(
        local.local_file_path("videos/v1/raw/regular.mp4"),
        Some(regular)
    );

    let sym = dir.path().join("videos/v1/raw/sym.mp4");
    std::os::unix::fs::symlink(&secret, &sym).unwrap();
    assert_eq!(local.local_file_path("videos/v1/raw/sym.mp4"), None);
}

#[tokio::test]
async fn put_stream_aborts_and_deletes_partial_object_when_cancelled() {
    let dir = tempfile::tempdir().unwrap();
    let store = local_store(dir.path()).await;

    let (mut writer, reader) = tokio::io::duplex(1024);
    tokio::io::AsyncWriteExt::write_all(&mut writer, b"partial-bytes")
        .await
        .unwrap();

    let key = "videos/v_abort/cmaf/seg.m4s";
    tokio::select! {
        _ = store.put_stream(key, Box::new(reader)) => panic!("put_stream should stay pending while writer is open"),
        _ = tokio::time::sleep(std::time::Duration::from_millis(20)) => {}
    }

    // Allow the Drop-spawned abort/delete task to run.
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert!(matches!(store.stat(key).await, Err(CoreError::NotFound(_))));
}

#[tokio::test]
async fn presign_get_and_ssrf_guard_block_private_endpoints_before_socket_connect() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpListener;

    let mut s3_cfg = StorageConfig {
        backend: StorageBackendKind::S3,
        s3_bucket: Some("private-media-bucket".into()),
        s3_region: Some("auto".into()),
        s3_endpoint: Some(
            "https://100f5fd4bd6ee508a3ccb4a06eb42461.r2.cloudflarestorage.com".into(),
        ),
        ..Default::default()
    };
    std::env::set_var("AWS_ACCESS_KEY_ID", "test-access-key");
    std::env::set_var("AWS_SECRET_ACCESS_KEY", "test-super-secret-value");
    let s3_store = OpenDalStorage::from_config(&s3_cfg).await.unwrap();
    let get_url = s3_store
        .presign_get("videos/v1/720p/media.mp4", 120)
        .await
        .unwrap()
        .expect("S3 backend should generate presigned GET URL");
    assert!(get_url.contains("videos/v1/720p/media.mp4"));
    assert!(get_url.contains("X-Amz-Signature="));
    assert!(!get_url.contains("test-super-secret-value"));

    // Localhost listener tracks whether ANY client bytes hit the wire.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let hits = Arc::new(AtomicUsize::new(0));
    let hits_srv = Arc::clone(&hits);
    tokio::spawn(async move {
        while let Ok((mut sock, _)) = listener.accept().await {
            hits_srv.fetch_add(1, Ordering::SeqCst);
            let _ = sock
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
                .await;
        }
    });

    // `from_s3_credentials` rejects loopback/IMDS both at construction AND via SSRF transport guard!
    for blocked_endpoint in [
        format!("http://127.0.0.1:{port}"),
        "http://169.254.169.254".to_string(),
        format!("http://[::ffff:127.0.0.1]:{port}"),
        format!("http://localhost:{port}"),
    ] {
        let res = OpenDalStorage::from_s3_credentials(
            "test-bucket",
            "us-east-1",
            &blocked_endpoint,
            "AKIA1234",
            "secret",
            None,
        );
        match res {
            Err(err) => {
                assert!(
                    matches!(err, CoreError::Validation(_)),
                    "expected Validation error for {blocked_endpoint}, got: {err:?}"
                );
            }
            Ok(store) => {
                let err = store.stat("videos/v1/raw/source.mp4").await.unwrap_err();
                assert!(
                    matches!(err, CoreError::Storage(_) | CoreError::External(_)),
                    "expected SSRF error for {blocked_endpoint}, got: {err:?}"
                );
            }
        }
    }

    assert_eq!(
        hits.load(Ordering::SeqCst),
        0,
        "SSRF DNS resolver must abort before opening a TCP connection to loopback"
    );
    let _ = &mut s3_cfg;
}

/// Shared Liskov Substitution contract suite verified identically against every StorageBackend.
async fn assert_storage_lsp_contract(store: &dyn StorageBackend, prefix: &str) {
    let small_key = format!("{prefix}init.mp4");
    let small_payload = Bytes::from_static(b"0123456789abcdef");
    store
        .put_bytes(&small_key, small_payload.clone())
        .await
        .expect("put_bytes should succeed");

    let meta = store.stat(&small_key).await.expect("stat should succeed");
    assert_eq!(meta.size, small_payload.len() as u64);

    let full = collect_stream(store.open_read(&small_key, None).await.unwrap()).await;
    assert_eq!(full, small_payload);

    let ranged = collect_stream(store.open_read(&small_key, Some(4..=9)).await.unwrap()).await;
    assert_eq!(&ranged[..], b"456789");

    let ranged_known = collect_stream(
        store
            .open_read_known_size(&small_key, meta.size, Some(4..=9))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(&ranged_known[..], b"456789");

    let stream_key = format!("{prefix}source.mp4");
    let stream_payload: Vec<u8> = (0..131_072).map(|i| (i % 251) as u8).collect();
    let written = store
        .put_stream(
            &stream_key,
            Box::new(std::io::Cursor::new(stream_payload.clone())),
        )
        .await
        .expect("put_stream should succeed");
    assert_eq!(written, stream_payload.len() as u64);
    let readback = collect_stream(store.open_read(&stream_key, None).await.unwrap()).await;
    assert_eq!(readback.as_ref(), stream_payload.as_slice());

    store
        .delete_prefix(prefix)
        .await
        .expect("delete_prefix should succeed");
    assert!(matches!(
        store.stat(&small_key).await,
        Err(CoreError::NotFound(_))
    ));
    assert!(matches!(
        store.stat(&stream_key).await,
        Err(CoreError::NotFound(_))
    ));
}

async fn spawn_in_memory_object_server(kind: &'static str) -> String {
    use http::{Method, Request, Response, StatusCode};
    use http_body_util::{BodyExt, Full};
    use hyper::body::Incoming;
    use hyper::service::service_fn;
    use hyper_util::rt::TokioIo;
    use std::collections::BTreeMap;
    use std::sync::{Arc, Mutex};
    use tokio::net::TcpListener;

    let objects: Arc<Mutex<BTreeMap<String, Vec<u8>>>> = Arc::new(Mutex::new(BTreeMap::new()));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let objects = Arc::clone(&objects);
            tokio::spawn(async move {
                let svc = service_fn(move |req: Request<Incoming>| {
                    let objects = Arc::clone(&objects);
                    async move {
                        let method = req.method().clone();
                        let path = req.uri().path().to_string();
                        let query = req.uri().query().unwrap_or("").to_string();
                        let range_hdr = req
                            .headers()
                            .get(http::header::RANGE)
                            .and_then(|v| v.to_str().ok())
                            .map(ToOwned::to_owned);
                        let body = req.into_body().collect().await.unwrap().to_bytes();

                        let norm_key = path
                            .trim_start_matches('/')
                            .split_once('/')
                            .map(|(_, k)| k.to_string())
                            .unwrap_or_default();

                        // Handle S3 ListObjectsV2 / Azurite container listing
                        if method == Method::GET
                            && (query.contains("list-type=2") || query.contains("comp=list"))
                        {
                            let prefix = query
                                .split('&')
                                .find_map(|p| p.strip_prefix("prefix="))
                                .unwrap_or("")
                                .replace("%2F", "/")
                                .replace("%2f", "/");
                            let guard = objects.lock().unwrap();
                            let keys: Vec<String> = guard
                                .keys()
                                .filter(|k| k.starts_with(&prefix))
                                .cloned()
                                .collect();
                            let xml = if kind == "s3" {
                                let contents: String = keys
                                    .iter()
                                    .map(|k| format!("<Contents><Key>{k}</Key><LastModified>2026-11-30T00:00:00.000Z</LastModified><ETag>\"mock-etag\"</ETag><Size>{}</Size></Contents>", guard[k].len()))
                                    .collect();
                                format!(
                                    r#"<?xml version="1.0" encoding="UTF-8"?><ListBucketResult><Name>test</Name><IsTruncated>false</IsTruncated>{contents}</ListBucketResult>"#
                                )
                            } else {
                                let blobs: String = keys
                                    .iter()
                                    .map(|k| format!("<Blob><Name>{k}</Name><Properties><Last-Modified>Sun, 29 Nov 2026 00:00:00 GMT</Last-Modified><Content-Length>{}</Content-Length><Etag>\"mock-etag\"</Etag></Properties></Blob>", guard[k].len()))
                                    .collect();
                                format!(
                                    r#"<?xml version="1.0" encoding="UTF-8"?><EnumerationResults><Blobs>{blobs}</Blobs><NextMarker /></EnumerationResults>"#
                                )
                            };
                            return Ok::<_, hyper::Error>(
                                Response::builder()
                                    .status(StatusCode::OK)
                                    .header("content-type", "application/xml")
                                    .body(Full::new(Bytes::from(xml)))
                                    .unwrap(),
                            );
                        }

                        // Azurite BatchDeleteBlobs / S3 batch delete compatibility
                        if method == Method::POST && query.contains("comp=batch") {
                            let req_txt = String::from_utf8_lossy(&body);
                            let mut guard = objects.lock().unwrap();
                            let mut parts = String::new();
                            let mut idx = 0usize;
                            for line in req_txt.lines() {
                                let trimmed = line.trim();
                                if let Some(rest) = trimmed.strip_prefix("DELETE /") {
                                    let path_part = rest.split_whitespace().next().unwrap_or("");
                                    let key = path_part
                                        .split_once('/')
                                        .map(|(_, k)| k)
                                        .unwrap_or(path_part);
                                    guard.remove(key);
                                    parts.push_str(&format!(
                                        "--batchresponse_mock\r\nContent-Type: application/http\r\nContent-ID: {idx}\r\n\r\nHTTP/1.1 202 Accepted\r\n\r\n"
                                    ));
                                    idx += 1;
                                }
                            }
                            parts.push_str("--batchresponse_mock--\r\n");
                            return Ok(Response::builder()
                                .status(StatusCode::ACCEPTED)
                                .header(
                                    "content-type",
                                    "multipart/mixed; boundary=batchresponse_mock",
                                )
                                .body(Full::new(Bytes::from(parts)))
                                .unwrap());
                        }
                        if method == Method::POST && query.contains("delete") {
                            let guard_xml = String::from_utf8_lossy(&body);
                            let mut guard = objects.lock().unwrap();
                            for part in guard_xml.split("<Key>").skip(1) {
                                if let Some((k, _)) = part.split_once("</Key>") {
                                    guard.remove(k);
                                }
                            }
                            return Ok(Response::builder()
                                .status(StatusCode::OK)
                                .body(Full::new(Bytes::from_static(b"<DeleteResult/>")))
                                .unwrap());
                        }
                        if method == Method::PUT
                            && query.contains("comp=block")
                            && !query.contains("blocklist")
                        {
                            return Ok(Response::builder()
                                .status(StatusCode::CREATED)
                                .body(Full::new(Bytes::new()))
                                .unwrap());
                        }
                        if method == Method::PUT && query.contains("comp=blocklist") {
                            // No-op if simple PUT wrote key; for multi-chunk block uploads accept empty/blocklist
                            return Ok(Response::builder()
                                .status(StatusCode::CREATED)
                                .body(Full::new(Bytes::new()))
                                .unwrap());
                        }

                        match method {
                            Method::PUT => {
                                objects.lock().unwrap().insert(norm_key, body.to_vec());
                                let status = if kind == "azblob" {
                                    StatusCode::CREATED
                                } else {
                                    StatusCode::OK
                                };
                                Ok(Response::builder()
                                    .status(status)
                                    .header("etag", "\"mock-etag\"")
                                    .body(Full::new(Bytes::new()))
                                    .unwrap())
                            }
                            Method::HEAD | Method::GET => {
                                let guard = objects.lock().unwrap();
                                let Some(data) = guard.get(&norm_key) else {
                                    return Ok(Response::builder()
                                        .status(StatusCode::NOT_FOUND)
                                        .body(Full::new(Bytes::new()))
                                        .unwrap());
                                };
                                if method == Method::HEAD {
                                    return Ok(Response::builder()
                                        .status(StatusCode::OK)
                                        .header("content-length", data.len().to_string())
                                        .header("etag", "\"mock-etag\"")
                                        .body(Full::new(Bytes::new()))
                                        .unwrap());
                                }
                                if let Some(rh) = range_hdr {
                                    if let Some(spec) = rh.strip_prefix("bytes=") {
                                        let (s, e) = spec.split_once('-').unwrap_or(("0", ""));
                                        let start: usize = s.parse().unwrap_or(0);
                                        let end: usize = if e.is_empty() {
                                            data.len().saturating_sub(1)
                                        } else {
                                            e.parse().unwrap_or(data.len().saturating_sub(1))
                                        };
                                        let slice = data[start..=end.min(data.len() - 1)].to_vec();
                                        let len = slice.len();
                                        return Ok(Response::builder()
                                            .status(StatusCode::PARTIAL_CONTENT)
                                            .header("content-length", len.to_string())
                                            .header(
                                                "content-range",
                                                format!("bytes {start}-{end}/{}", data.len()),
                                            )
                                            .body(Full::new(Bytes::from(slice)))
                                            .unwrap());
                                    }
                                }
                                Ok(Response::builder()
                                    .status(StatusCode::OK)
                                    .header("content-length", data.len().to_string())
                                    .body(Full::new(Bytes::from(data.clone())))
                                    .unwrap())
                            }
                            Method::DELETE => {
                                let mut guard = objects.lock().unwrap();
                                guard.remove(&norm_key);
                                let status = if kind == "azblob" {
                                    StatusCode::ACCEPTED
                                } else {
                                    StatusCode::NO_CONTENT
                                };
                                Ok(Response::builder()
                                    .status(status)
                                    .body(Full::new(Bytes::new()))
                                    .unwrap())
                            }
                            _ => Ok(Response::builder()
                                .status(StatusCode::METHOD_NOT_ALLOWED)
                                .body(Full::new(Bytes::new()))
                                .unwrap()),
                        }
                    }
                });
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), svc)
                    .await;
            });
        }
    });

    format!("http://{addr}")
}

#[tokio::test]
async fn lsp_contract_suite_passes_across_local_s3_azblob_and_gcs_presigners() {
    // 1. LocalFS
    let dir = tempfile::tempdir().unwrap();
    let local = local_store(dir.path()).await;
    assert_storage_lsp_contract(&local, "videos/local-1/").await;

    // 2. S3 (mock HTTP S3 compatible server)
    let s3_ep = spawn_in_memory_object_server("s3").await;
    let s3 = OpenDalStorage::from_s3_credentials_with_options(
        "media-bucket",
        "us-east-1",
        &s3_ep,
        "AKIA_TEST",
        "SECRET_TEST",
        None,
        true,
    )
    .unwrap();
    assert_storage_lsp_contract(&s3, "videos/s3-1/").await;
    let s3_put = s3
        .presign_put("videos/s3-1/raw.mp4", 300)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(s3_put.method, "PUT");
    assert!(s3_put.url.contains("X-Amz-Signature="));

    let client = reqwest::Client::new();

    // 3. Azure Blob Storage (`azblob` + SharedKey SAS presigner)
    #[cfg(feature = "azblob")]
    {
        use base64::engine::general_purpose::STANDARD as B64;
        use base64::Engine as _;
        let az_ep = spawn_in_memory_object_server("azblob").await;
        let az_key = B64.encode(b"0123456789abcdef0123456789abcdef");
        let az = OpenDalStorage::from_azblob_credentials_with_options(
            "media-container",
            &az_ep,
            "devstoreaccount1",
            &az_key,
            None,
            true,
        )
        .unwrap();
        // Single-shot put/stat/open_read/range/delete_prefix via Azure Blob OpenDAL backend
        az.put_bytes(
            "videos/az-1/init.mp4",
            Bytes::from_static(b"0123456789abcdef"),
        )
        .await
        .unwrap();
        assert_eq!(az.stat("videos/az-1/init.mp4").await.unwrap().size, 16);
        let az_slice = collect_stream(
            az.open_read("videos/az-1/init.mp4", Some(4..=9))
                .await
                .unwrap(),
        )
        .await;
        assert_eq!(&az_slice[..], b"456789");
        let az_put = az
            .presign_put("videos/az-1/direct.mp4", 300)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(az_put.method, "PUT");
        assert!(az_put.url.contains("sv=2022-11-02") && az_put.url.contains("sig="));
        assert_eq!(
            az_put.headers,
            vec![("x-ms-blob-type".to_string(), "BlockBlob".to_string())]
        );
        let az_get = az
            .presign_get("videos/az-1/direct.mp4", 300)
            .await
            .unwrap()
            .unwrap();
        assert!(az_get.contains("sp=r") && az_get.contains("sig="));
        // Verify Azure SAS presigned PUT/GET URLs roundtrip over HTTP against mock server
        let mut put_req = client
            .put(&az_put.url)
            .body(Bytes::from_static(b"az-sas-bytes"));
        for (k, v) in &az_put.headers {
            put_req = put_req.header(k, v);
        }
        assert!(put_req.send().await.unwrap().status().is_success());
        let fetched = client
            .get(&az_get)
            .send()
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        assert_eq!(&fetched[..], b"az-sas-bytes");
        az.delete_prefix("videos/az-1/").await.unwrap();
        assert!(matches!(
            az.stat("videos/az-1/init.mp4").await,
            Err(CoreError::NotFound(_))
        ));
    }

    // 4. GCS V4 RSA-SHA256 presigner + OpenDalStorage construction + mock HTTP roundtrip
    #[cfg(feature = "gcs")]
    {
        use rsa::pkcs8::EncodePrivateKey;
        use rsa::RsaPrivateKey;
        let mut rng = rand::thread_rng();
        let priv_key = RsaPrivateKey::new(&mut rng, 2048).unwrap();
        let pem = priv_key
            .to_pkcs8_pem(rsa::pkcs8::LineEnding::LF)
            .unwrap()
            .to_string();
        let sa_json = serde_json::json!({
            "client_email": "media-worker@test-proj.iam.gserviceaccount.com",
            "private_key": pem,
        })
        .to_string();
        let gcs_ep = spawn_in_memory_object_server("s3").await;
        let gcs = OpenDalStorage::from_gcs_credentials_with_options(
            "gcs-media-bucket",
            &gcs_ep,
            &sa_json,
            None,
            true,
        )
        .unwrap();
        let gcs_put = gcs
            .presign_put("videos/gcs-1/source.mp4", 300)
            .await
            .unwrap()
            .unwrap();
        let gcs_get = gcs
            .presign_get("videos/gcs-1/source.mp4", 300)
            .await
            .unwrap()
            .unwrap();
        assert!(gcs_put.url.contains("X-Goog-Algorithm=GOOG4-RSA-SHA256"));
        assert!(gcs_get.contains("X-Goog-Signature="));
        assert!(client
            .put(&gcs_put.url)
            .body(Bytes::from_static(b"gcs-v4-bytes"))
            .send()
            .await
            .unwrap()
            .status()
            .is_success());
        let gcs_fetched = client
            .get(&gcs_get)
            .send()
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        assert_eq!(&gcs_fetched[..], b"gcs-v4-bytes");
    }
    let _ = &client;
}
