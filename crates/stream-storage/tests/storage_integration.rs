use bytes::{Bytes, BytesMut};
use futures_util::StreamExt;
use stream_core::{
    BoxAsyncRead, ByteStream, CoreError, StorageBackend, StorageBackendKind, StorageConfig,
    UploadHandle,
};
use stream_storage::OpenDalStorage;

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
async fn public_url_and_upload_lifecycle_stubs_behave_as_specified() {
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

    let no_public_cfg = StorageConfig {
        backend: StorageBackendKind::Local,
        local_root: dir.path().to_string_lossy().into_owned(),
        public_base_url: None,
        ..Default::default()
    };
    let no_public_store = OpenDalStorage::from_config(&no_public_cfg).await.unwrap();
    assert_eq!(
        no_public_store.public_url("videos/v1/cmaf/master.m3u8"),
        None
    );

    let handle = UploadHandle {
        upload_id: "up_1".into(),
        target_key: "videos/v1/raw/source.mp4".into(),
        backend_upload_id: None,
    };
    assert!(matches!(
        store.init_upload("up_1", "videos/v1/raw/source.mp4").await,
        Err(CoreError::External(_))
    ));
    let reader: BoxAsyncRead = Box::new(std::io::Cursor::new(b"chunk".to_vec()));
    assert!(matches!(
        store.append_upload_chunk(&handle, 0, reader).await,
        Err(CoreError::External(_))
    ));
    assert!(matches!(
        store
            .finalize_upload(&handle, "videos/v1/raw/source.mp4")
            .await,
        Err(CoreError::External(_))
    ));
    assert!(matches!(
        store.abort_upload(&handle).await,
        Err(CoreError::External(_))
    ));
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
