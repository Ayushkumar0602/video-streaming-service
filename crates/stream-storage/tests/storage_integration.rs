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
