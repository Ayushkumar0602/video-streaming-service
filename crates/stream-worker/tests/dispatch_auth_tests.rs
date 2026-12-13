use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{Duration as ChronoDuration, Utc};
use stream_core::{ComputeDispatchRequest, ComputeExecutor, CoreError};
use stream_worker::adapters::{
    EcsTaskExecutor, EcsTaskRuntimeConfig, KubernetesJobExecutor, KubernetesJobTemplate,
    KubernetesTokenSource,
};
use stream_worker::dispatch::aws_creds::{AwsCredentialChain, ResolvedAwsCredentials};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::Mutex as AsyncMutex;

static ENV_LOCK: AsyncMutex<()> = AsyncMutex::const_new(());

const TEST_CA_CERT_PEM: &str = "\
-----BEGIN CERTIFICATE-----
MIIC7DCCAdSgAwIBAgIUIr6hW5jGsVU2NSRAgdInTc2ZUvswDQYJKoZIhvcNAQEL
BQAwFjEUMBIGA1UEAwwLdGVzdC1rOHMtY2EwHhcNMjYxMjA4MDYwMjQwWhcNMzYx
MjA1MDYwMjQwWjAWMRQwEgYDVQQDDAt0ZXN0LWs4cy1jYTCCASIwDQYJKoZIhvcN
AQEBBQADggEPADCCAQoCggEBAKYW9J0YC5VJF0GLWPQNrid6uPAh3a35sgg4FwQr
JIpzH89QS+sffDkuO0awRp5xZH2pB9PptnTAebHD4AyT0eum7sTGTXTNjyI44nqR
LcgYDP8gDBfl5+NFr1+TxXopSpG+lj8sUQBi/wE46Pzen6bARj9kAliqAwUzoimH
yky7vVUHE6Cz7DjgVkaAgwtP+eeTYhhD5Y3XXKibkLwvy2IC3TPKYnGcFMRAxfW/
AcY8uzp+Qqn6b1tUQPTtUrP2xkgV7d/vWyzU5vQHkFz1W21j7Nj6xrZLOeEa4Mv6
K+YBhaSM5KoN/nLaRjmCX/jfjXUwgggLUWB2Xg391N+QFQMCAwEAAaMyMDAwHQYD
VR0OBBYEFLKvfKLOLgbVB4s8QJQ9Gn6zOsRhMA8GA1UdEwEB/wQFMAMBAf8wDQYJ
KoZIhvcNAQELBQADggEBAE/uAcOo3WW81fEKZTBfYsLtXs2/Jt6ny1rk8i4LklD+
HeEeWZgcrv+ORzJB0YYLyAIR/bZ1QgYBGTtqtkQdYzz9wENnGv4Jlwa9EFmRuzim
hUKmJyDZdoQ89Z978jKO7SUIHbYJa8hYcaPdYnzkE8tufl221qDYW/f/lemwNIUq
OWm7DlHdeO5FGt2iiGq9GtBD6LcI0I4k/Qf6fgi2ZF59e/ITGgLIg48FJQbQGKgm
/e3hYVTaGi3uf4eIediTYz6VLkmXyKFjvUcgCFAxZOIx/NopzJQMa8c760lFeznO
sc5YKDrw+WNKbjYgH+ceOUpKLQs143LxFTYJ++QVN/U=
-----END CERTIFICATE-----";

const AWS_ENV_KEYS: &[&str] = &[
    "AWS_ACCESS_KEY_ID",
    "AWS_SECRET_ACCESS_KEY",
    "AWS_SESSION_TOKEN",
    "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
    "AWS_CONTAINER_CREDENTIALS_FULL_URI",
    "AWS_CONTAINER_AUTHORIZATION_TOKEN",
    "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE",
    "AWS_WEB_IDENTITY_TOKEN_FILE",
    "AWS_ROLE_ARN",
    "AWS_ROLE_SESSION_NAME",
    "AWS_STS_REGIONAL_ENDPOINTS",
    "AWS_REGION",
    "AWS_DEFAULT_REGION",
    "AWS_EC2_METADATA_DISABLED",
];

struct EnvGuard {
    prev: Vec<(&'static str, Option<String>)>,
}

impl EnvGuard {
    fn clean_aws() -> Self {
        let mut prev = Vec::with_capacity(AWS_ENV_KEYS.len());
        for &k in AWS_ENV_KEYS {
            prev.push((k, std::env::var(k).ok()));
            std::env::remove_var(k);
        }
        Self { prev }
    }
}

impl Drop for EnvGuard {
    fn drop(&mut self) {
        for (k, val) in self.prev.drain(..) {
            match val {
                Some(v) => std::env::set_var(k, v),
                None => std::env::remove_var(k),
            }
        }
    }
}

#[derive(Debug, Clone)]
struct CapturedRequest {
    method: String,
    path: String,
    headers: HashMap<String, String>,
    body: String,
}

async fn read_http_request(stream: &mut tokio::net::TcpStream) -> Option<CapturedRequest> {
    let mut buf = Vec::with_capacity(8192);
    let mut tmp = [0u8; 4096];
    let mut header_end = None;
    let mut content_len = 0usize;

    loop {
        let n = stream.read(&mut tmp).await.ok()?;
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&tmp[..n]);
        if header_end.is_none() {
            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                header_end = Some(pos + 4);
                let hdr_str = String::from_utf8_lossy(&buf[..pos]);
                for line in hdr_str.lines().skip(1) {
                    if let Some((k, v)) = line.split_once(':') {
                        if k.trim().eq_ignore_ascii_case("content-length") {
                            content_len = v.trim().parse().unwrap_or(0);
                        }
                    }
                }
            }
        }
        if let Some(end) = header_end {
            if buf.len() >= end + content_len {
                break;
            }
        }
    }

    let end = header_end?;
    let hdr_str = String::from_utf8_lossy(&buf[..end]).to_string();
    let mut lines = hdr_str.lines();
    let req_line = lines.next().unwrap_or("");
    let mut parts = req_line.split_whitespace();
    let method = parts.next().unwrap_or("").to_string();
    let path = parts.next().unwrap_or("").to_string();

    let mut headers = HashMap::new();
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
        }
    }
    let body = String::from_utf8_lossy(&buf[end..]).to_string();
    Some(CapturedRequest {
        method,
        path,
        headers,
        body,
    })
}

async fn spawn_router_server<F>(handler: F) -> (String, Arc<Mutex<Vec<CapturedRequest>>>)
where
    F: Fn(&CapturedRequest, usize) -> (&'static str, &'static str, String) + Send + Sync + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let captured = Arc::new(Mutex::new(Vec::new()));
    let captured_clone = Arc::clone(&captured);
    let handler = Arc::new(handler);
    let counter = Arc::new(AtomicUsize::new(0));

    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let captured_inner = Arc::clone(&captured_clone);
            let handler_inner = Arc::clone(&handler);
            let counter_inner = Arc::clone(&counter);
            tokio::spawn(async move {
                if let Some(req) = read_http_request(&mut stream).await {
                    let idx = counter_inner.fetch_add(1, Ordering::SeqCst);
                    let (status, content_type, resp_body) = handler_inner(&req, idx);
                    captured_inner.lock().unwrap().push(req);
                    let resp = format!(
                        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp_body}",
                        resp_body.len()
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                }
            });
        }
    });

    (format!("http://{addr}"), captured)
}

#[tokio::test]
async fn ecs_adapter_uses_container_credentials_and_attaches_security_token() {
    let _lock = ENV_LOCK.lock().await;
    let _guard = EnvGuard::clean_aws();

    let exp = (Utc::now() + ChronoDuration::hours(1)).to_rfc3339();
    let exp_clone = exp.clone();
    let (meta_url, meta_reqs) = spawn_router_server(move |req, _| {
        if req.method == "GET" && req.path == "/v2/credentials/task-role-1" {
            let body = serde_json::json!({
                "AccessKeyId": "ASIACONTAINERKEY123",
                "SecretAccessKey": "container-secret-xyz",
                "Token": "container-session-token-xyz",
                "Expiration": exp_clone,
            })
            .to_string();
            ("200 OK", "application/json", body)
        } else {
            ("404 Not Found", "application/json", "{}".into())
        }
    })
    .await;

    let (ecs_url, ecs_reqs) = spawn_router_server(|_, _| {
        (
            "200 OK",
            "application/json",
            r#"{"tasks":[{"taskArn":"arn:aws:ecs:us-east-1:123:task/container-1"}]}"#.into(),
        )
    })
    .await;

    std::env::set_var(
        "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
        "/v2/credentials/task-role-1",
    );
    std::env::set_var("AWS_CONTAINER_AUTHORIZATION_TOKEN", "ecs-auth-secret-99");

    let chain = Arc::new(AwsCredentialChain::new().with_ecs_metadata_base_url(meta_url));
    let exec = EcsTaskExecutor::new(ecs_url, "prod-cluster", "worker-def:5", "worker", true)
        .unwrap()
        .with_region("us-east-1")
        .with_runtime_config(EcsTaskRuntimeConfig {
            subnets: vec!["subnet-auth-1".into()],
            ..Default::default()
        })
        .with_credential_chain(chain);

    let receipt = exec
        .dispatch_job(ComputeDispatchRequest {
            job_id: "job_container_1".into(),
            video_id: "vid_container_1".into(),
            storage_location: "s3".into(),
            tenant_id: None,
            attempt: None,
            dispatch_generation: None,
        })
        .await
        .expect("ECS dispatch via container credentials should succeed");

    assert_eq!(
        receipt.execution_ref,
        "arn:aws:ecs:us-east-1:123:task/container-1"
    );

    let meta_captured = meta_reqs.lock().unwrap();
    assert_eq!(meta_captured.len(), 1);
    assert_eq!(
        meta_captured[0]
            .headers
            .get("authorization")
            .map(String::as_str),
        Some("ecs-auth-secret-99")
    );

    let ecs_captured = ecs_reqs.lock().unwrap();
    assert_eq!(ecs_captured.len(), 1);
    let headers = &ecs_captured[0].headers;
    assert_eq!(
        headers.get("x-amz-security-token").map(String::as_str),
        Some("container-session-token-xyz")
    );
    let auth = headers
        .get("authorization")
        .expect("authorization required");
    assert!(auth.starts_with("AWS4-HMAC-SHA256 Credential=ASIACONTAINERKEY123/"));
    assert!(auth.contains("/us-east-1/ecs/aws4_request"));
    assert!(auth.contains("x-amz-security-token"));
    assert!(headers.contains_key("x-amz-date"));
}

#[tokio::test]
async fn ecs_adapter_uses_container_full_uri_with_auth_token_file_and_rejects_ssrf() {
    let _lock = ENV_LOCK.lock().await;
    let _guard = EnvGuard::clean_aws();

    let dir = tempfile::tempdir().unwrap();
    let auth_file = dir.path().join("auth-token");
    std::fs::write(&auth_file, "pod-identity-bearer\n").unwrap();

    let exp = (Utc::now() + ChronoDuration::hours(1)).to_rfc3339();
    let (meta_url, meta_reqs) = spawn_router_server(move |req, _| {
        if req.path == "/v1/credentials" {
            let body = serde_json::json!({
                "AccessKeyId": "ASIAFULLURIKEY",
                "SecretAccessKey": "full-uri-secret",
                "Token": "full-uri-session",
                "Expiration": exp,
            })
            .to_string();
            ("200 OK", "application/json", body)
        } else {
            ("404 Not Found", "application/json", "{}".into())
        }
    })
    .await;

    std::env::set_var(
        "AWS_CONTAINER_CREDENTIALS_FULL_URI",
        format!("{meta_url}/v1/credentials"),
    );
    std::env::set_var("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE", &auth_file);

    let chain = AwsCredentialChain::new().with_imds_disabled(true);
    let resolved: ResolvedAwsCredentials = chain.resolve().await.unwrap();
    assert_eq!(resolved.access_key_id, "ASIAFULLURIKEY");
    assert_eq!(resolved.session_token.as_deref(), Some("full-uri-session"));
    assert_eq!(
        meta_reqs.lock().unwrap()[0]
            .headers
            .get("authorization")
            .map(String::as_str),
        Some("pod-identity-bearer")
    );

    // SSRF guard: reject IMDS IP, private non-loopback HTTP, and public plain HTTP
    for bad_uri in [
        "http://169.254.169.254/latest/meta-data/iam/security-credentials/",
        "http://10.0.0.5/creds",
        "http://evil.example.com/creds",
        "https://user:pass@evil.example.com/creds",
    ] {
        std::env::set_var("AWS_CONTAINER_CREDENTIALS_FULL_URI", bad_uri);
        let err = AwsCredentialChain::new()
            .with_imds_disabled(true)
            .resolve()
            .await
            .expect_err("unsafe AWS_CONTAINER_CREDENTIALS_FULL_URI must fail");
        assert!(matches!(
            err,
            CoreError::External(_) | CoreError::Validation(_)
        ));
    }
}

#[tokio::test]
async fn aws_credential_chain_supports_irsa_sts_json_and_xml() {
    let _lock = ENV_LOCK.lock().await;
    let _guard = EnvGuard::clean_aws();

    let dir = tempfile::tempdir().unwrap();
    let jwt_path = dir.path().join("web-identity-token");
    std::fs::write(&jwt_path, "eyJhbGciOiJSUzI1NiIsInR5cCI6IkpXVCJ9.test.sig\n").unwrap();

    let exp = (Utc::now() + ChronoDuration::hours(1)).to_rfc3339();
    let exp_json = exp.clone();
    let (sts_json_url, sts_json_reqs) = spawn_router_server(move |_, _| {
        let body = serde_json::json!({
            "AssumeRoleWithWebIdentityResponse": {
                "AssumeRoleWithWebIdentityResult": {
                    "Credentials": {
                        "AccessKeyId": "ASIAIRSAJSON1",
                        "SecretAccessKey": "irsa-json-secret",
                        "SessionToken": "irsa-json-session",
                        "Expiration": exp_json,
                    }
                }
            }
        })
        .to_string();
        ("200 OK", "application/json", body)
    })
    .await;

    std::env::set_var("AWS_WEB_IDENTITY_TOKEN_FILE", &jwt_path);
    std::env::set_var(
        "AWS_ROLE_ARN",
        "arn:aws:iam::123456789012:role/stream-worker",
    );
    std::env::set_var("AWS_ROLE_SESSION_NAME", "worker-pod-1");

    let creds_json = AwsCredentialChain::new()
        .with_sts_endpoint(sts_json_url)
        .with_imds_disabled(true)
        .resolve_for_region("eu-west-1")
        .await
        .unwrap();
    assert_eq!(creds_json.access_key_id, "ASIAIRSAJSON1");
    assert_eq!(
        creds_json.session_token.as_deref(),
        Some("irsa-json-session")
    );
    let body = sts_json_reqs.lock().unwrap()[0].body.clone();
    assert!(body.contains("Action=AssumeRoleWithWebIdentity"));
    assert!(body.contains("RoleSessionName=worker-pod-1"));
    assert!(body.contains("WebIdentityToken=eyJhbGciOiJSUzI1NiIsInR5cCI6IkpXVCJ9.test.sig"));

    // Also verify XML response parsing
    let (sts_xml_url, _) = spawn_router_server(move |_, _| {
        let xml = format!(
            "<AssumeRoleWithWebIdentityResponse>\
               <AssumeRoleWithWebIdentityResult>\
                 <Credentials>\
                   <AccessKeyId>ASIAIRSAXML2</AccessKeyId>\
                   <SecretAccessKey>irsa-xml-secret</SecretAccessKey>\
                   <SessionToken>irsa-xml-session</SessionToken>\
                   <Expiration>{exp}</Expiration>\
                 </Credentials>\
               </AssumeRoleWithWebIdentityResult>\
             </AssumeRoleWithWebIdentityResponse>"
        );
        ("200 OK", "text/xml", xml)
    })
    .await;

    let creds_xml = AwsCredentialChain::new()
        .with_sts_endpoint(sts_xml_url)
        .with_imds_disabled(true)
        .resolve()
        .await
        .unwrap();
    assert_eq!(creds_xml.access_key_id, "ASIAIRSAXML2");
    assert_eq!(creds_xml.session_token.as_deref(), Some("irsa-xml-session"));
}

#[tokio::test]
async fn aws_credential_chain_supports_imdsv2_and_caches_until_refresh_window() {
    let _lock = ENV_LOCK.lock().await;
    let _guard = EnvGuard::clean_aws();

    // 1. Long expiration: second resolve must use cache (only 1 credential fetch).
    let cred_fetches_cached = Arc::new(AtomicUsize::new(0));
    let fetches_clone = Arc::clone(&cred_fetches_cached);
    let (imds_url, imds_reqs) = spawn_router_server(move |req, _| {
        if req.method == "PUT" && req.path == "/latest/api/token" {
            assert_eq!(
                req.headers
                    .get("x-aws-ec2-metadata-token-ttl-seconds")
                    .map(String::as_str),
                Some("21600")
            );
            ("200 OK", "text/plain", "imds-v2-token-abc".into())
        } else if req.method == "GET" && req.path == "/latest/meta-data/iam/security-credentials/" {
            assert_eq!(
                req.headers
                    .get("x-aws-ec2-metadata-token")
                    .map(String::as_str),
                Some("imds-v2-token-abc")
            );
            ("200 OK", "text/plain", "stream-ec2-role\n".into())
        } else if req.method == "GET"
            && req.path == "/latest/meta-data/iam/security-credentials/stream-ec2-role"
        {
            fetches_clone.fetch_add(1, Ordering::SeqCst);
            let exp = (Utc::now() + ChronoDuration::hours(2)).to_rfc3339();
            let body = serde_json::json!({
                "Code": "Success",
                "AccessKeyId": "ASIAIMDSKEY1",
                "SecretAccessKey": "imds-secret-1",
                "Token": "imds-session-1",
                "Expiration": exp,
            })
            .to_string();
            ("200 OK", "application/json", body)
        } else {
            ("404 Not Found", "text/plain", "not found".into())
        }
    })
    .await;

    let chain = AwsCredentialChain::new().with_imds_base_url(imds_url);
    let c1 = chain.resolve().await.unwrap();
    let c2 = chain.resolve().await.unwrap();
    assert_eq!(c1.access_key_id, "ASIAIMDSKEY1");
    assert_eq!(c2.access_key_id, "ASIAIMDSKEY1");
    assert_eq!(cred_fetches_cached.load(Ordering::SeqCst), 1);
    assert_eq!(imds_reqs.lock().unwrap().len(), 3);

    // 2. Near expiration (inside 60s refresh window): second resolve must refresh.
    let cred_fetches_refresh = Arc::new(AtomicUsize::new(0));
    let fetches_clone2 = Arc::clone(&cred_fetches_refresh);
    let (imds_refresh_url, _) = spawn_router_server(move |req, _| {
        if req.method == "PUT" && req.path == "/latest/api/token" {
            ("200 OK", "text/plain", "imds-v2-token-ref".into())
        } else if req.method == "GET" && req.path == "/latest/meta-data/iam/security-credentials/" {
            ("200 OK", "text/plain", "stream-ec2-role".into())
        } else {
            let n = fetches_clone2.fetch_add(1, Ordering::SeqCst) + 1;
            let exp = (Utc::now() + ChronoDuration::seconds(30)).to_rfc3339();
            let body = serde_json::json!({
                "Code": "Success",
                "AccessKeyId": format!("ASIAIMDSREFRESH{n}"),
                "SecretAccessKey": "imds-secret-ref",
                "Token": format!("imds-session-ref-{n}"),
                "Expiration": exp,
            })
            .to_string();
            ("200 OK", "application/json", body)
        }
    })
    .await;

    let refresh_chain = AwsCredentialChain::new().with_imds_base_url(imds_refresh_url);
    let r1 = refresh_chain.resolve().await.unwrap();
    let r2 = refresh_chain.resolve().await.unwrap();
    assert_eq!(r1.access_key_id, "ASIAIMDSREFRESH1");
    assert_eq!(r2.access_key_id, "ASIAIMDSREFRESH2");
    assert_eq!(cred_fetches_refresh.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn aws_credential_chain_respects_precedence_order() {
    let _lock = ENV_LOCK.lock().await;
    let _guard = EnvGuard::clean_aws();

    let (meta_url, meta_reqs) = spawn_router_server(|_, _| {
        (
            "200 OK",
            "application/json",
            r#"{"AccessKeyId":"ASIACONTAINER","SecretAccessKey":"s","Token":"t"}"#.into(),
        )
    })
    .await;

    std::env::set_var("AWS_ACCESS_KEY_ID", "AKIASTATICENV");
    std::env::set_var("AWS_SECRET_ACCESS_KEY", "static-secret");
    std::env::set_var("AWS_SESSION_TOKEN", "static-session");
    std::env::set_var("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI", "/v2/creds");

    let creds = AwsCredentialChain::new()
        .with_ecs_metadata_base_url(meta_url)
        .with_imds_disabled(true)
        .resolve()
        .await
        .unwrap();
    assert_eq!(creds.access_key_id, "AKIASTATICENV");
    assert_eq!(creds.session_token.as_deref(), Some("static-session"));
    assert_eq!(meta_reqs.lock().unwrap().len(), 0);
}

#[tokio::test]
async fn ecs_adapter_fails_closed_when_no_credentials_resolve() {
    let _lock = ENV_LOCK.lock().await;
    let _guard = EnvGuard::clean_aws();

    let (ecs_url, ecs_reqs) = spawn_router_server(|_, _| {
        (
            "200 OK",
            "application/json",
            r#"{"tasks":[{"taskArn":"arn:aws:ecs:us-east-1:123:task/never"}]}"#.into(),
        )
    })
    .await;

    let chain = Arc::new(AwsCredentialChain::new().with_imds_disabled(true));
    let exec = EcsTaskExecutor::new(ecs_url, "prod-cluster", "worker:1", "worker", true)
        .unwrap()
        .with_region("us-east-1")
        .with_runtime_config(EcsTaskRuntimeConfig {
            subnets: vec!["subnet-auth-2".into()],
            ..Default::default()
        })
        .with_credential_chain(chain);

    let err = exec
        .dispatch_job(ComputeDispatchRequest {
            job_id: "job_fail_closed".into(),
            video_id: "vid_fail_closed".into(),
            storage_location: "s3".into(),
            tenant_id: None,
            attempt: None,
            dispatch_generation: None,
        })
        .await
        .expect_err("ECS dispatch must fail closed when no credentials resolve");

    assert!(matches!(err, CoreError::External(_)));
    assert_eq!(
        ecs_reqs.lock().unwrap().len(),
        0,
        "ECS RunTask endpoint must never receive an unsigned HTTP request"
    );
}

#[tokio::test]
async fn k8s_adapter_reads_incluster_token_and_ca_file() {
    let dir = tempfile::tempdir().unwrap();
    let token_path = dir.path().join("token");
    let ca_path = dir.path().join("ca.crt");
    std::fs::write(&token_path, "sa-token-v1\n").unwrap();
    std::fs::write(&ca_path, TEST_CA_CERT_PEM).unwrap();

    let (k8s_url, k8s_reqs) = spawn_router_server(|_, idx| {
        let body = format!(r#"{{"metadata":{{"name":"job-{idx}"}}}}"#);
        ("201 Created", "application/json", body)
    })
    .await;

    let token_source = KubernetesTokenSource::from_files(&token_path, &ca_path)
        .with_reload_ttl(Duration::from_secs(60));

    let exec = KubernetesJobExecutor::with_template(
        k8s_url.clone(),
        "media",
        "ghcr.io/example/worker:v1",
        None,
        Some("stream-sa".into()),
        KubernetesJobTemplate::default(),
        true,
    )
    .unwrap()
    .with_token_source(token_source)
    .unwrap();

    exec.dispatch_job(ComputeDispatchRequest {
        job_id: "job_k8s_auth_1".into(),
        video_id: "vid_1".into(),
        storage_location: "s3".into(),
        tenant_id: None,
        attempt: None,
        dispatch_generation: None,
    })
    .await
    .unwrap();

    // Rotate the projected ServiceAccount token on disk
    std::fs::write(&token_path, "sa-token-v2-rotated\n").unwrap();

    exec.dispatch_job(ComputeDispatchRequest {
        job_id: "job_k8s_auth_2".into(),
        video_id: "vid_2".into(),
        storage_location: "s3".into(),
        tenant_id: None,
        attempt: None,
        dispatch_generation: None,
    })
    .await
    .unwrap();

    let reqs = k8s_reqs.lock().unwrap();
    assert_eq!(reqs.len(), 2);
    assert_eq!(
        reqs[0].headers.get("authorization").map(String::as_str),
        Some("Bearer sa-token-v1")
    );
    assert_eq!(
        reqs[1].headers.get("authorization").map(String::as_str),
        Some("Bearer sa-token-v2-rotated")
    );

    // Also verify invalid ca.crt PEM fails client validation when template.ca_cert_pem is absent
    let bad_ca_path = dir.path().join("bad-ca.crt");
    std::fs::write(&bad_ca_path, "not-a-pem-cert").unwrap();
    let bad_source = KubernetesTokenSource::from_files(&token_path, &bad_ca_path);
    let err = KubernetesJobExecutor::with_template(
        k8s_url,
        "media",
        "ghcr.io/example/worker:v1",
        None,
        None,
        KubernetesJobTemplate::default(),
        true,
    )
    .unwrap()
    .with_token_source(bad_source)
    .expect_err("invalid ca.crt PEM must be rejected");
    assert!(matches!(err, CoreError::Validation(_)));
}
