//! Optional isolated AWS ECS `RunTask` adapter implementing [`stream_core::ComputeExecutor`].
//! Core worker orchestration never depends on vendor APIs; ECS SigV4 signing stays contained here.

use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use chrono::Utc;
use hmac::{Hmac, Mac};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use stream_core::{
    validate_webhook_target_url, ComputeDispatchReceipt, ComputeDispatchRequest, ComputeExecutor,
    CoreError, CoreResult,
};

use super::build_compute_http_client;
use crate::dispatch::aws_creds::AwsCredentialChain;
use zeroize::Zeroize;

type HmacSha256 = Hmac<Sha256>;

/// Optional AWS SigV4 credentials for calling native AWS ECS API directly.
#[derive(Clone, Default)]
pub struct AwsSigV4Config {
    pub region: String,
    pub access_key_id: String,
    pub secret_access_key: String,
    pub session_token: Option<String>,
}

impl Drop for AwsSigV4Config {
    fn drop(&mut self) {
        self.region.zeroize();
        self.access_key_id.zeroize();
        self.secret_access_key.zeroize();
        if let Some(ref mut tok) = self.session_token {
            tok.zeroize();
        }
    }
}

impl fmt::Debug for AwsSigV4Config {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AwsSigV4Config")
            .field("region", &self.region)
            .field("access_key_id", &self.access_key_id)
            .field("secret_access_key", &"[redacted]")
            .finish()
    }
}

/// Runtime network/capacity/resource configuration for dispatched ECS tasks.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EcsTaskRuntimeConfig {
    pub launch_type: Option<String>,
    pub spot_fallback: bool,
    pub subnets: Vec<String>,
    pub security_groups: Vec<String>,
    pub assign_public_ip: bool,
    pub cpu: Option<String>,
    pub memory: Option<String>,
    pub ephemeral_storage_gib: Option<u32>,
}

/// Dispatches each job to AWS ECS `RunTask` with native SigV4 signing.
#[derive(Clone, Debug)]
pub struct EcsTaskExecutor {
    endpoint_url: String,
    cluster: String,
    task_definition: String,
    container_name: String,
    region: String,
    runtime: EcsTaskRuntimeConfig,
    sigv4: Option<AwsSigV4Config>,
    credential_chain: Arc<AwsCredentialChain>,
    http: reqwest::Client,
}

impl EcsTaskExecutor {
    pub fn new(
        endpoint_url: impl Into<String>,
        cluster: impl Into<String>,
        task_definition: impl Into<String>,
        container_name: impl Into<String>,
        allow_private_endpoints: bool,
    ) -> CoreResult<Self> {
        let endpoint_url = endpoint_url.into().trim().to_string();
        let cluster = cluster.into().trim().to_string();
        let task_definition = task_definition.into().trim().to_string();
        let container_name = container_name.into().trim().to_string();
        let container_name = if container_name.is_empty() {
            "worker".to_string()
        } else {
            container_name
        };
        if endpoint_url.is_empty() || cluster.is_empty() || task_definition.is_empty() {
            return Err(CoreError::Validation(
                "EcsTaskExecutor requires endpoint_url, cluster, and task_definition".into(),
            ));
        }
        validate_webhook_target_url("ecs.endpoint_url", &endpoint_url, allow_private_endpoints)?;
        let region = std::env::var("AWS_REGION")
            .ok()
            .or_else(|| std::env::var("AWS_DEFAULT_REGION").ok())
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "us-east-1".to_string());
        Ok(Self {
            endpoint_url,
            cluster,
            task_definition,
            container_name,
            region,
            runtime: EcsTaskRuntimeConfig::default(),
            sigv4: None,
            credential_chain: Arc::new(AwsCredentialChain::try_new()?),
            http: build_compute_http_client(allow_private_endpoints, None)?,
        })
    }

    pub fn with_region(mut self, region: impl Into<String>) -> Self {
        let trimmed = region.into().trim().to_string();
        if !trimmed.is_empty() {
            self.region = trimmed;
        }
        self
    }

    pub fn with_runtime_config(mut self, runtime: EcsTaskRuntimeConfig) -> Self {
        self.runtime = runtime;
        self
    }

    pub fn with_http_client(mut self, http: reqwest::Client) -> Self {
        self.http = http;
        self
    }

    pub fn with_credential_chain(mut self, chain: Arc<AwsCredentialChain>) -> Self {
        self.credential_chain = chain;
        self
    }

    pub fn with_sigv4(mut self, sigv4: Option<AwsSigV4Config>) -> Self {
        self.sigv4 = sigv4.filter(|c| {
            !c.region.trim().is_empty()
                && !c.access_key_id.trim().is_empty()
                && !c.secret_access_key.trim().is_empty()
        });
        if let Some(ref cfg) = self.sigv4 {
            self.region = cfg.region.trim().to_string();
        }
        self
    }

    fn effective_launch_type(&self) -> &str {
        self.runtime
            .launch_type
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("FARGATE")
    }

    /// Validates runtime configuration before calling ECS `RunTask`.
    pub fn validate_runtime(&self) -> CoreResult<()> {
        let launch_type = self.effective_launch_type();
        let requires_awsvpc_subnets = launch_type.eq_ignore_ascii_case("FARGATE")
            || launch_type.eq_ignore_ascii_case("FARGATE_SPOT");
        let has_subnets = self.runtime.subnets.iter().any(|s| !s.trim().is_empty());
        if requires_awsvpc_subnets && !has_subnets {
            return Err(CoreError::Validation(format!(
                "ECS launch_type '{launch_type}' requires at least one subnet in ecs_subnets"
            )));
        }
        Ok(())
    }

    /// Builds the `RunTask` JSON request body cleanly for tests and dispatch.
    pub fn build_runtask_payload(&self, req: &ComputeDispatchRequest) -> Value {
        self.build_runtask_payload_with_override(req, None, "")
    }

    fn build_runtask_payload_with_override(
        &self,
        req: &ComputeDispatchRequest,
        launch_type_override: Option<&str>,
        token_suffix: &str,
    ) -> Value {
        let mut env_vars = vec![
            json!({ "name": "STREAM_VIDEO_ID", "value": req.video_id }),
            json!({ "name": "STREAM_STORAGE_LOCATION", "value": req.storage_location }),
        ];
        if let Some(ref tid) = req.tenant_id {
            env_vars.push(json!({ "name": "STREAM_TENANT_ID", "value": tid }));
        }

        let mut container_override = json!({
            "name": self.container_name,
            "command": ["--mode", "worker-once", "--job-id", req.job_id],
            "environment": env_vars
        });
        if let Some(ref cpu) = self.runtime.cpu {
            if let Ok(n) = cpu.trim().parse::<u64>() {
                container_override["cpu"] = json!(n);
            }
        }
        if let Some(ref mem) = self.runtime.memory {
            if let Ok(n) = mem.trim().parse::<u64>() {
                container_override["memory"] = json!(n);
            }
        }

        let mut overrides = json!({
            "containerOverrides": [container_override]
        });
        if let Some(ref cpu) = self.runtime.cpu {
            if !cpu.trim().is_empty() {
                overrides["cpu"] = json!(cpu.trim());
            }
        }
        if let Some(ref mem) = self.runtime.memory {
            if !mem.trim().is_empty() {
                overrides["memory"] = json!(mem.trim());
            }
        }
        if let Some(gib) = self.runtime.ephemeral_storage_gib {
            if gib > 0 {
                overrides["ephemeralStorage"] = json!({ "sizeInGiB": gib });
            }
        }

        let attempt = req.attempt.unwrap_or(1).max(1);
        let client_token = if token_suffix.is_empty() {
            ecs_client_token(&req.job_id, attempt, req.dispatch_generation)
        } else {
            let mut combined = ecs_client_token(&req.job_id, attempt, req.dispatch_generation);
            let max_prefix = 64usize.saturating_sub(token_suffix.len());
            if combined.len() > max_prefix {
                combined.truncate(max_prefix);
            }
            format!("{combined}{token_suffix}")
        };
        let mut body = json!({
            "cluster": self.cluster,
            "taskDefinition": self.task_definition,
            "clientToken": client_token,
            "overrides": overrides
        });

        let launch_type = launch_type_override.unwrap_or_else(|| self.effective_launch_type());
        if launch_type.eq_ignore_ascii_case("FARGATE_SPOT") {
            body["capacityProviderStrategy"] =
                json!([{ "capacityProvider": "FARGATE_SPOT", "weight": 1 }]);
        } else {
            body["launchType"] = json!(launch_type);
        }

        if !self.runtime.subnets.is_empty() {
            let mut vpc = json!({
                "subnets": self.runtime.subnets,
                "assignPublicIp": if self.runtime.assign_public_ip { "ENABLED" } else { "DISABLED" }
            });
            if !self.runtime.security_groups.is_empty() {
                vpc["securityGroups"] = json!(self.runtime.security_groups);
            }
            body["networkConfiguration"] = json!({ "awsvpcConfiguration": vpc });
        }

        body
    }
}

fn ecs_client_token(job_id: &str, attempt: u32, dispatch_generation: Option<u32>) -> String {
    let suffix = match dispatch_generation.filter(|&g| g > 1) {
        Some(gen_num) => format!("-g{gen_num}a{}", attempt.max(1)),
        None => format!("-a{}", attempt.max(1)),
    };
    let max_prefix = 64usize.saturating_sub(suffix.len());
    let mut prefix: String = job_id
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '-' || *c == '_')
        .take(max_prefix)
        .collect();
    while prefix.ends_with('-') || prefix.ends_with('_') {
        prefix.pop();
    }
    if prefix.is_empty() {
        prefix = "stream-job".to_string();
    }
    format!("{prefix}{suffix}")
}

fn extract_host_from_url(url: &str) -> CoreResult<String> {
    let rest = url
        .strip_prefix("https://")
        .or_else(|| url.strip_prefix("http://"))
        .ok_or_else(|| CoreError::Validation(format!("invalid HTTP URL '{url}'")))?;
    let host = rest.split('/').next().unwrap_or(rest).trim();
    if host.is_empty() {
        return Err(CoreError::Validation(format!("missing host in '{url}'")));
    }
    Ok(host.to_string())
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> Vec<u8> {
    let mut mac = HmacSha256::new_from_slice(key).expect("HMAC accepts any key length");
    mac.update(data);
    mac.finalize().into_bytes().to_vec()
}

fn sha256_hex(data: &[u8]) -> String {
    hex::encode(Sha256::digest(data))
}

fn extract_canonical_uri_from_url(endpoint_url: &str) -> CoreResult<String> {
    let parsed = reqwest::Url::parse(endpoint_url.trim()).map_err(|err| {
        CoreError::Validation(format!("invalid HTTP URL '{endpoint_url}': {err}"))
    })?;
    let path = parsed.path();
    if path.is_empty() {
        Ok("/".to_string())
    } else {
        Ok(path.to_string())
    }
}

fn build_ecs_sigv4_headers(
    sigv4: &AwsSigV4Config,
    endpoint_url: &str,
    amz_target: &str,
    payload: &[u8],
) -> CoreResult<(String, String, String)> {
    let host = extract_host_from_url(endpoint_url)?;
    let canonical_uri = extract_canonical_uri_from_url(endpoint_url)?;
    let now = Utc::now();
    let amz_date = now.format("%Y%m%dT%H%M%SZ").to_string();
    let date_stamp = now.format("%Y%m%d").to_string();
    let payload_hash = sha256_hex(payload);

    let mut headers = vec![
        ("content-type", "application/x-amz-json-1.1"),
        ("host", host.as_str()),
        ("x-amz-date", amz_date.as_str()),
    ];
    let session_token = sigv4
        .session_token
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    if let Some(tok) = session_token {
        headers.push(("x-amz-security-token", tok));
    }
    headers.push(("x-amz-target", amz_target));
    headers.sort_by(|a, b| a.0.cmp(b.0));

    let canonical_headers: String = headers.iter().map(|(k, v)| format!("{k}:{v}\n")).collect();
    let signed_headers: String = headers
        .iter()
        .map(|(k, _)| *k)
        .collect::<Vec<_>>()
        .join(";");
    let canonical_request =
        format!("POST\n{canonical_uri}\n\n{canonical_headers}\n{signed_headers}\n{payload_hash}");
    let scope = format!("{date_stamp}/{}/ecs/aws4_request", sigv4.region.trim());
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}",
        sha256_hex(canonical_request.as_bytes())
    );

    let k_date = hmac_sha256(
        format!("AWS4{}", sigv4.secret_access_key.trim()).as_bytes(),
        date_stamp.as_bytes(),
    );
    let k_region = hmac_sha256(&k_date, sigv4.region.trim().as_bytes());
    let k_service = hmac_sha256(&k_region, b"ecs");
    let k_signing = hmac_sha256(&k_service, b"aws4_request");
    let signature = hex::encode(hmac_sha256(&k_signing, string_to_sign.as_bytes()));

    let authorization = format!(
        "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed_headers}, Signature={signature}",
        sigv4.access_key_id.trim()
    );
    Ok((amz_date, payload_hash, authorization))
}

impl EcsTaskExecutor {
    async fn send_runtask(
        &self,
        sigv4: &AwsSigV4Config,
        req: &ComputeDispatchRequest,
        launch_type_override: Option<&str>,
        token_suffix: &str,
    ) -> CoreResult<(Vec<String>, Vec<String>)> {
        let payload_val =
            self.build_runtask_payload_with_override(req, launch_type_override, token_suffix);
        let payload = serde_json::to_vec(&payload_val).map_err(|err| {
            CoreError::External(format!("failed serializing ECS RunTask payload: {err}"))
        })?;
        let amz_target = "AmazonECSV20141113.RunTask";

        let (amz_date, _, auth_hdr) =
            build_ecs_sigv4_headers(sigv4, &self.endpoint_url, amz_target, &payload)?;

        let mut builder = self
            .http
            .post(&self.endpoint_url)
            .header("content-type", "application/x-amz-json-1.1")
            .header("x-amz-target", amz_target)
            .header("x-amz-date", amz_date)
            .header("authorization", auth_hdr);

        if let Some(tok) = sigv4
            .session_token
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            builder = builder.header("x-amz-security-token", tok);
        }

        let resp =
            builder.body(payload).send().await.map_err(|err| {
                CoreError::External(format!("ECS RunTask dispatch failed: {err}"))
            })?;
        if !resp.status().is_success() {
            let status = resp.status();
            let txt = resp.text().await.unwrap_or_default();
            return Err(CoreError::External(format!(
                "ECS RunTask rejected ({status}): {txt}"
            )));
        }
        let val: Value = resp.json().await.map_err(|err| {
            CoreError::External(format!("invalid ECS RunTask JSON response: {err}"))
        })?;
        let task_arns: Vec<String> = val
            .get("tasks")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(|t| t.get("taskArn").and_then(Value::as_str).map(str::to_string))
                    .collect()
            })
            .unwrap_or_default();
        let failures: Vec<String> = val
            .get("failures")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .map(|f| {
                        f.get("reason")
                            .and_then(Value::as_str)
                            .unwrap_or("unknown")
                            .to_string()
                    })
                    .collect()
            })
            .unwrap_or_default();
        Ok((task_arns, failures))
    }
}

#[async_trait]
impl ComputeExecutor for EcsTaskExecutor {
    fn executor_name(&self) -> &'static str {
        "ecs"
    }

    async fn dispatch_job(
        &self,
        req: ComputeDispatchRequest,
    ) -> CoreResult<ComputeDispatchReceipt> {
        self.validate_runtime()?;

        let sigv4 = if let Some(ref static_cfg) = self.sigv4 {
            static_cfg.clone()
        } else {
            let resolved = self
                .credential_chain
                .resolve_for_region(&self.region)
                .await
                .map_err(|err| {
                    CoreError::External(format!(
                        "ECS RunTask aborted (fail-closed, no AWS credentials resolved): {err}"
                    ))
                })?;
            AwsSigV4Config {
                region: self.region.clone(),
                access_key_id: resolved.access_key_id.clone(),
                secret_access_key: resolved.secret_access_key.clone(),
                session_token: resolved.session_token.clone(),
            }
        };

        let (task_arns, failures) = self.send_runtask(&sigv4, &req, None, "").await?;
        if let Some(task_arn) = task_arns.into_iter().next() {
            return Ok(ComputeDispatchReceipt {
                executor: self.executor_name().to_string(),
                execution_ref: task_arn,
            });
        }

        let is_capacity_failure = failures.iter().any(|r| {
            let upper = r.to_ascii_uppercase();
            upper.starts_with("RESOURCE:") || upper.contains("CAPACITY")
        });
        if self.runtime.spot_fallback
            && self
                .effective_launch_type()
                .eq_ignore_ascii_case("FARGATE_SPOT")
            && is_capacity_failure
        {
            if let Ok((fallback_arns, _)) = self
                .send_runtask(&sigv4, &req, Some("FARGATE"), "-od")
                .await
            {
                if let Some(task_arn) = fallback_arns.into_iter().next() {
                    return Ok(ComputeDispatchReceipt {
                        executor: self.executor_name().to_string(),
                        execution_ref: task_arn,
                    });
                }
            }
        }

        let failure_detail = if failures.is_empty() {
            "RunTask returned empty tasks list".to_string()
        } else {
            failures.join(", ")
        };
        Err(CoreError::External(format!(
            "ECS RunTask failed without launching a task: {failure_detail}"
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::adapters::test_support::spawn_mock_http_server;

    #[tokio::test]
    async fn ecs_sigv4_signs_runtask_with_spot_strategy_vpc_network_and_client_token() {
        let (url, rx) = spawn_mock_http_server(
            "200 OK",
            r#"{"tasks":[{"taskArn":"arn:aws:ecs:us-east-1:123:task/abc"}]}"#,
        )
        .await;

        let exec = EcsTaskExecutor::new(url, "prod-ecs", "stream-worker:7", "worker", true)
            .unwrap()
            .with_runtime_config(EcsTaskRuntimeConfig {
                launch_type: Some("FARGATE_SPOT".into()),
                spot_fallback: false,
                subnets: vec!["subnet-111".into(), "subnet-222".into()],
                security_groups: vec!["sg-999".into()],
                assign_public_ip: false,
                cpu: Some("2048".into()),
                memory: Some("4096".into()),
                ephemeral_storage_gib: Some(50),
            })
            .with_sigv4(Some(AwsSigV4Config {
                region: "us-east-1".into(),
                access_key_id: "AKIAIOSFODNN7EXAMPLE".into(),
                secret_access_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into(),
                session_token: Some("sess-tok-123".into()),
            }));

        let receipt = exec
            .dispatch_job(ComputeDispatchRequest {
                job_id: "job_ecs_42".into(),
                video_id: "vid_42".into(),
                storage_location: "s3".into(),
                tenant_id: None,
                attempt: None,
                dispatch_generation: None,
            })
            .await
            .unwrap();
        assert_eq!(receipt.execution_ref, "arn:aws:ecs:us-east-1:123:task/abc");

        let captured = rx.await.unwrap();
        let auth = captured
            .headers
            .iter()
            .find(|(k, _)| k == "authorization")
            .map(|(_, v)| v.as_str())
            .unwrap();
        assert!(auth.starts_with("AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/"));
        assert!(auth.contains("/us-east-1/ecs/aws4_request"));

        let body: Value = serde_json::from_str(&captured.body).unwrap();
        assert_eq!(
            body.pointer("/capacityProviderStrategy/0/capacityProvider")
                .and_then(Value::as_str),
            Some("FARGATE_SPOT")
        );
        assert_eq!(
            body.pointer("/clientToken").and_then(Value::as_str),
            Some("job_ecs_42-a1")
        );
        assert_eq!(
            body.pointer("/networkConfiguration/awsvpcConfiguration/subnets/0")
                .and_then(Value::as_str),
            Some("subnet-111")
        );
        assert_eq!(
            body.pointer("/overrides/ephemeralStorage/sizeInGiB")
                .and_then(Value::as_u64),
            Some(50)
        );
    }

    #[tokio::test]
    async fn ecs_runtask_fails_on_partial_failures_and_scopes_client_token_by_attempt() {
        let (url, _rx) = spawn_mock_http_server(
            "200 OK",
            r#"{"tasks":[],"failures":[{"reason":"RESOURCE:CPU"}]}"#,
        )
        .await;

        let exec = EcsTaskExecutor::new(url, "prod-ecs", "stream-worker:7", "transcoder-c", true)
            .unwrap()
            .with_runtime_config(EcsTaskRuntimeConfig {
                launch_type: Some("FARGATE".into()),
                subnets: vec!["subnet-111".into()],
                ..Default::default()
            })
            .with_sigv4(Some(AwsSigV4Config {
                region: "us-east-1".into(),
                access_key_id: "AKIAIOSFODNN7EXAMPLE".into(),
                secret_access_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into(),
                session_token: None,
            }));

        assert_ne!(
            ecs_client_token("job-1", 2, None),
            ecs_client_token("job-1", 1, None)
        );
        assert_ne!(
            ecs_client_token("job-1", 1, Some(2)),
            ecs_client_token("job-1", 1, Some(1))
        );
        assert!(!ecs_client_token(&"a".repeat(80), 2, None).ends_with("--a2"));

        let payload = exec.build_runtask_payload(&ComputeDispatchRequest {
            job_id: "job-1".into(),
            video_id: "vid-1".into(),
            storage_location: "s3".into(),
            tenant_id: None,
            attempt: Some(2),
            dispatch_generation: Some(3),
        });
        assert_eq!(
            payload
                .pointer("/overrides/containerOverrides/0/name")
                .and_then(Value::as_str),
            Some("transcoder-c")
        );
        assert_eq!(
            payload.pointer("/clientToken").and_then(Value::as_str),
            Some("job-1-g3a2")
        );

        let err = exec
            .dispatch_job(ComputeDispatchRequest {
                job_id: "job-1".into(),
                video_id: "vid-1".into(),
                storage_location: "s3".into(),
                tenant_id: None,
                attempt: Some(2),
                dispatch_generation: None,
            })
            .await
            .expect_err("HTTP 200 with empty tasks and failures[] must fail");
        assert!(matches!(err, CoreError::External(_)));
        assert!(err.to_string().contains("RESOURCE:CPU"));

        // Missing subnets validation for FARGATE.
        let missing_subnet_exec = EcsTaskExecutor::new(
            "https://ecs.us-east-1.amazonaws.com",
            "c",
            "td:1",
            "worker",
            false,
        )
        .unwrap()
        .with_sigv4(Some(AwsSigV4Config {
            region: "us-east-1".into(),
            access_key_id: "AKIA".into(),
            secret_access_key: "SECRET".into(),
            session_token: None,
        }));
        let err = missing_subnet_exec
            .dispatch_job(ComputeDispatchRequest {
                job_id: "j1".into(),
                video_id: "v1".into(),
                storage_location: "s3".into(),
                tenant_id: None,
                attempt: None,
                dispatch_generation: None,
            })
            .await
            .expect_err("FARGATE without subnets must fail validation");
        assert!(matches!(err, CoreError::Validation(_)));

        assert_eq!(
            extract_canonical_uri_from_url("https://ecs.us-east-1.amazonaws.com").unwrap(),
            "/"
        );
        assert_eq!(
            extract_canonical_uri_from_url("https://proxy.internal/ecs-api/v1").unwrap(),
            "/ecs-api/v1"
        );
    }
}
