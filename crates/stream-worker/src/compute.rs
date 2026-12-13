//! Embedded compute executor and adapter/crypto re-exports.

use async_trait::async_trait;
pub use stream_core::{
    is_aes128_encryption_mode, resolve_aes128_derivation_secret, StaticAes128KeyProvider,
};
use stream_core::{ComputeDispatchReceipt, ComputeDispatchRequest, ComputeExecutor, CoreResult};

pub use crate::adapters::{
    AwsSigV4Config, EcsTaskExecutor, EcsTaskRuntimeConfig, ExternalWebhookExecutor,
    KubernetesJobExecutor, KubernetesJobTemplate, KubernetesTokenSource,
};

/// In-process embedded worker dispatch executor (default single-node / DaemonSet mode).
#[derive(Debug, Clone, Copy, Default)]
pub struct EmbeddedWorkerExecutor;

#[async_trait]
impl ComputeExecutor for EmbeddedWorkerExecutor {
    fn executor_name(&self) -> &'static str {
        "embedded"
    }

    async fn dispatch_job(
        &self,
        req: ComputeDispatchRequest,
    ) -> CoreResult<ComputeDispatchReceipt> {
        Ok(ComputeDispatchReceipt {
            executor: self.executor_name().to_string(),
            execution_ref: req.job_id,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn embedded_executor_dispatches_cleanly() {
        let exec = EmbeddedWorkerExecutor;
        let receipt = exec
            .dispatch_job(ComputeDispatchRequest {
                job_id: "job_42".into(),
                video_id: "vid_42".into(),
                storage_location: "r2".into(),
                tenant_id: None,
                attempt: None,
                dispatch_generation: None,
            })
            .await
            .unwrap();
        assert_eq!(receipt.executor, "embedded");
        assert_eq!(receipt.execution_ref, "job_42");
    }
}
