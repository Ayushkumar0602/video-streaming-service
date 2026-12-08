//! Background worker pipeline and HTTP webhook delivery for `stream-worker`.

pub mod adapters;
pub mod cancellation;
pub mod compute;
pub mod control_client;
pub mod deletion;
pub mod disk;
pub mod dispatch;
pub mod http_control_client;
pub mod maintenance;
pub mod media_runner;
pub mod orchestrator;
pub mod outbox;
pub mod webhook;

pub use cancellation::CancellationRegistry;
pub use compute::{
    is_aes128_encryption_mode, resolve_aes128_derivation_secret, EcsTaskExecutor,
    EmbeddedWorkerExecutor, ExternalWebhookExecutor, KubernetesJobExecutor, KubernetesTokenSource,
    StaticAes128KeyProvider,
};
pub use control_client::{
    DirectSqlTransferAdapter, DirectSqlWorkerClient, HttpObjectTransfer, PresignedUploadTarget,
    WorkerActiveState, WorkerControlClient, WorkerTransferAdapter,
};
pub use disk::{cleanup_stale_staging_dirs, OsStagingDiskProbe};
pub use dispatch::{
    AwsCredentialChain, ComputeDispatchBridge, ResolvedAwsCredentials,
    DEFAULT_MAX_CONCURRENT_DISPATCHES,
};
pub use http_control_client::{resolve_worker_control_token_from_env, HttpWorkerControlClient};
pub use maintenance::{
    cleanup_expired_uploads_with, MaintenanceCoordinator, MAINTENANCE_LEADER_LOCK_ID,
};
pub use media_runner::{
    ArtifactUploadItem, MediaPipelineRunner, MediaRunnerConfig, StreamArtifactUploader,
    StreamUploaderConfig, UploadPhase,
};
pub use orchestrator::{OrchestratorDeps, PipelineOrchestrator, WorkerConfig};
pub use outbox::{OutboxDispatcher, DEFAULT_OUTBOX_MAX_ATTEMPTS};
pub use webhook::HttpWebhookNotifier;
