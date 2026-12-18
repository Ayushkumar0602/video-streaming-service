//! SOLID port traits and DTOs decoupling `stream-core` from storage, DB, media, auth, and webhook adapters.

pub mod auth_ops;
pub mod media;
pub mod metadata;
pub mod queue;
pub mod storage;

pub use auth_ops::{
    authorize_tenant_access, enforce_tenant_isolation, AllowAllAuthPolicy, AuthContext, AuthPolicy,
    BoxAsyncRead, ByteStream, CachedManifest, ClusterControlBus, ClusterEvent, DiagnosticLogEntry,
    DiagnosticsLogStore, EdgeUrlSigner, InProcessControlBus, MaintenanceLockGuard, ManifestCache,
    ManifestCacheKey, MetricsRecorder, NoopDiagnosticsLogStore, NoopEdgeUrlSigner,
    NoopManifestCache, NoopMetricsRecorder, NoopReadyStatusCache, NoopWebhookNotifier,
    ProgressSink, ReadyStatusCache, ReadyVideoSummary, TenantScope, WebhookEvent, WebhookNotifier,
};
#[cfg(test)]
pub(crate) use media::{existing_ancestor, statvfs_block_size};
pub use media::{
    ConcatChunksRequest, ConcatRungSpec, EncodedTrack, EncryptionKeyProvider, EncryptionSpec,
    MediaInspector, OsStagingDiskProbe, PackageArtifacts, PackageRequest, Packager,
    SplitChunksArtifacts, SplitChunksRequest, StagingDiskProbe, TranscodeArtifacts,
    TranscodeEngine, TranscodeRequest,
};
pub use metadata::{
    AuditLogStore, ControlPlaneConfigStore, DeletionQueueStore, FinalizeVideoCompletion,
    IdempotencyStore, LeaderElectionStore, MetadataStore, TenantQuotaStore, UploadSessionStore,
    VideoRepository, WebhookOutboxStore, WorkerTelemetryStore,
};
pub use queue::{
    ComputeExecutor, HeartbeatOutcome, JobDispatcherPort, JobQueue, NoopJobDispatcher,
};
pub use storage::{
    mask_secret, CompletedPartSpec, DefaultStorageResolver, EncryptedSecret,
    MultipartUploadStorage, ObjectMeta, PresignedUploadTarget, PresignedUrlStorage,
    R2StatusSummary, RuntimeR2Config, SecretCipher, SignedPartTarget, StagingGarbageCollector,
    StorageBackend, StorageDeliveryHints, StorageObjectIo, StorageProfileRegistry, StorageResolver,
    StorageRuntimeStatus, UploadHandle,
};

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::sync::atomic::{AtomicU8, Ordering};
    use std::sync::Arc;

    use super::*;
    use crate::VideoStatus;

    #[tokio::test]
    async fn default_auth_and_noop_webhook_are_object_safe() {
        let auth: Arc<dyn AuthPolicy> = Arc::new(AllowAllAuthPolicy);
        let hook: Arc<dyn WebhookNotifier> = Arc::new(NoopWebhookNotifier);
        assert!(auth.authorize(AuthContext::default()).await.is_ok());
        assert!(hook
            .notify(WebhookEvent::ready("vid_1", None))
            .await
            .is_ok());
    }

    #[test]
    fn all_port_traits_compile_as_trait_objects() {
        let _storage: Option<Arc<dyn StorageBackend>> = None;
        let _storage_io: Option<Arc<dyn StorageObjectIo>> = None;
        let _storage_presign: Option<Arc<dyn PresignedUrlStorage>> = None;
        let _storage_mp: Option<Arc<dyn MultipartUploadStorage>> = None;
        let _storage_gc: Option<Arc<dyn StagingGarbageCollector>> = None;
        let _metadata: Option<Arc<dyn MetadataStore>> = None;
        let _video_repo: Option<Arc<dyn VideoRepository>> = None;
        let _upload_store: Option<Arc<dyn UploadSessionStore>> = None;
        let _idem_store: Option<Arc<dyn IdempotencyStore>> = None;
        let _outbox_store: Option<Arc<dyn WebhookOutboxStore>> = None;
        let _audit_store: Option<Arc<dyn AuditLogStore>> = None;
        let _del_store: Option<Arc<dyn DeletionQueueStore>> = None;
        let _cp_cfg_store: Option<Arc<dyn ControlPlaneConfigStore>> = None;
        let _quota_store: Option<Arc<dyn TenantQuotaStore>> = None;
        let _leader_store: Option<Arc<dyn LeaderElectionStore>> = None;
        let _telemetry_store: Option<Arc<dyn WorkerTelemetryStore>> = None;
        let _queue: Option<Arc<dyn JobQueue>> = None;
        let _inspector: Option<Arc<dyn MediaInspector>> = None;
        let _transcoder: Option<Arc<dyn TranscodeEngine>> = None;
        let _packager: Option<Arc<dyn Packager>> = None;
        let _auth: Option<Arc<dyn AuthPolicy>> = None;
        let _webhook: Option<Arc<dyn WebhookNotifier>> = None;
        let _diagnostics: Option<Arc<dyn DiagnosticsLogStore>> = None;
        let _manifest_cache: Option<Arc<dyn ManifestCache>> = None;
        let _ready_cache: Option<Arc<dyn ReadyStatusCache>> = None;
        let _url_signer: Option<Arc<dyn EdgeUrlSigner>> = None;
        let _metrics: Option<Arc<dyn MetricsRecorder>> = None;
        let _dispatcher: Option<Arc<dyn JobDispatcherPort>> = None;
    }

    #[test]
    fn noop_metrics_recorder_is_safe_and_empty() {
        let recorder = NoopMetricsRecorder;
        recorder.record_http_request("/v1/videos", 200, 0.012);
        recorder.record_cache_lookup("manifest", true);
        recorder.record_rate_limit_rejected("tenant");
        recorder.record_upload_bytes("tus", 1024);
        recorder.record_transcode_job("completed", "libx264", Some(1.5));
        recorder.record_queue_claim_wait(0.25);
        recorder.record_webhook_outbox("delivered");
        recorder.record_compute_dispatch("embedded", "dispatched");
        recorder.record_storage_error("open_read");
        assert!(recorder.render_prometheus().is_empty());
    }

    #[test]
    fn webhook_event_constructors_populate_expected_fields() {
        let ready = WebhookEvent::ready("vid_123", Some("https://example.com/hook".into()));
        assert_eq!(ready.event_type, "video.ready");
        assert_eq!(ready.video_id, "vid_123");
        assert_eq!(ready.status, VideoStatus::Ready);
        assert_eq!(ready.error_message, None);
        assert_eq!(
            ready.override_url.as_deref(),
            Some("https://example.com/hook")
        );

        let failed = WebhookEvent::failed("vid_456", "ffprobe failed", None);
        assert_eq!(failed.event_type, "video.failed");
        assert_eq!(failed.video_id, "vid_456");
        assert_eq!(failed.status, VideoStatus::Failed);
        assert_eq!(failed.error_message.as_deref(), Some("ffprobe failed"));
        assert_eq!(failed.override_url, None);
    }

    #[test]
    fn progress_sink_invokes_thread_safe_callback() {
        let latest = Arc::new(AtomicU8::new(0));
        let latest_clone = Arc::clone(&latest);
        let sink: ProgressSink = Arc::new(move |pct| {
            latest_clone.store(pct, Ordering::SeqCst);
        });
        sink(75);
        assert_eq!(latest.load(Ordering::SeqCst), 75);
    }

    #[test]
    fn auth_context_and_tenant_scope_support_default_debug_clone() {
        let ctx = AuthContext::default();
        let cloned_ctx = ctx.clone();
        assert_eq!(ctx, cloned_ctx);
        assert!(!format!("{ctx:?}").is_empty());

        let scope = TenantScope::default();
        let cloned_scope = scope.clone();
        assert_eq!(scope, cloned_scope);
        assert!(!format!("{scope:?}").is_empty());

        let tenant_admin = TenantScope {
            tenant_id: Some("tenant-a".into()),
            subject: Some("sub-1".into()),
            roles: vec!["admin".into()],
        };
        assert!(!tenant_admin.is_global_admin());
        assert!(authorize_tenant_access(&tenant_admin, Some("tenant-a"), "video").is_ok());
        assert!(authorize_tenant_access(&tenant_admin, Some("tenant-b"), "video").is_err());
        assert!(authorize_tenant_access(&tenant_admin, None, "video").is_err());

        let global_admin = TenantScope {
            tenant_id: None,
            subject: Some("sub-root".into()),
            roles: vec!["admin".into()],
        };
        assert!(global_admin.is_global_admin());
        assert!(authorize_tenant_access(&global_admin, Some("tenant-b"), "video").is_ok());
    }

    #[test]
    fn os_staging_disk_probe_uses_f_frsize_over_f_bsize_and_rejects_relative_missing_ancestor() {
        assert_eq!(statvfs_block_size(4096, 65536), 4096);
        assert_eq!(statvfs_block_size(0, 8192), 8192);
        assert!(existing_ancestor(Path::new("nonexistent-dir-xyz/sub")).is_none());
        assert!(OsStagingDiskProbe
            .free_bytes(Path::new("nonexistent-dir-xyz/sub"))
            .is_err());
        assert!(OsStagingDiskProbe
            .total_bytes(Path::new("nonexistent-dir-xyz/sub"))
            .is_err());
    }
}
