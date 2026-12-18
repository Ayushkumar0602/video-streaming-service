//! Integration tests for `VaultTransitKmsWrapper`, `AwsKmsHttpWrapper`, and `EnvelopeSecretCipher`.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use base64::Engine as _;
use hmac::{Hmac, Mac};
use http_body_util::{BodyExt, Full};
use hyper::body::{Bytes, Incoming};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use stream_core::{AppConfig, KmsConfig, KmsProviderKind, SecretCipher};
use stream_storage::kms::{
    build_kms_secret_cipher, AwsKmsCredentials, AwsKmsHttpWrapper, VaultTransitKmsWrapper,
};
use stream_storage::EnvelopeSecretCipher;
use tokio::net::TcpListener;

type RecordedRequest = (String, String, HashMap<String, String>, Value);

async fn spawn_mock_kms_server<F>(handler: F) -> (String, Arc<Mutex<Vec<RecordedRequest>>>)
where
    F: Fn(String, String, HashMap<String, String>, Value) -> (StatusCode, Value)
        + Send
        + Sync
        + 'static,
{
    spawn_mock_kms_server_raw(move |method, path, headers, body_bytes| {
        let json_body: Value = serde_json::from_slice(&body_bytes).unwrap_or(Value::Null);
        handler(method, path, headers, json_body)
    })
    .await
}

async fn spawn_mock_kms_server_raw<F>(handler: F) -> (String, Arc<Mutex<Vec<RecordedRequest>>>)
where
    F: Fn(String, String, HashMap<String, String>, Vec<u8>) -> (StatusCode, Value)
        + Send
        + Sync
        + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let requests: Arc<Mutex<Vec<RecordedRequest>>> = Arc::new(Mutex::new(Vec::new()));
    let requests_clone = Arc::clone(&requests);
    let handler = Arc::new(handler);

    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let io = TokioIo::new(stream);
            let requests_ref = Arc::clone(&requests_clone);
            let handler_ref = Arc::clone(&handler);

            tokio::spawn(async move {
                let svc = service_fn(move |req: Request<Incoming>| {
                    let requests_inner = Arc::clone(&requests_ref);
                    let handler_inner = Arc::clone(&handler_ref);
                    async move {
                        let method = req.method().as_str().to_string();
                        let path = req.uri().path().to_string();
                        let mut headers = HashMap::new();
                        for (name, val) in req.headers() {
                            if let Ok(v) = val.to_str() {
                                headers.insert(name.as_str().to_ascii_lowercase(), v.to_string());
                            }
                        }
                        let body_bytes = req
                            .into_body()
                            .collect()
                            .await
                            .map(|b| b.to_bytes())
                            .unwrap_or_default()
                            .to_vec();
                        let json_body: Value =
                            serde_json::from_slice(&body_bytes).unwrap_or(Value::Null);
                        requests_inner.lock().unwrap().push((
                            method.clone(),
                            path.clone(),
                            headers.clone(),
                            json_body,
                        ));

                        let (status, resp_json) = handler_inner(method, path, headers, body_bytes);
                        let resp_bytes = serde_json::to_vec(&resp_json).unwrap();
                        let mut builder = Response::builder()
                            .status(status)
                            .header("content-type", "application/json");
                        if status.is_redirection() {
                            builder = builder.header("location", "http://169.254.169.254/latest");
                        }
                        Ok::<_, hyper::Error>(
                            builder.body(Full::new(Bytes::from(resp_bytes))).unwrap(),
                        )
                    }
                });
                let _ = http1::Builder::new().serve_connection(io, svc).await;
            });
        }
    });

    (format!("http://{addr}"), requests)
}

#[tokio::test]
async fn vault_transit_envelope_cipher_roundtrips_and_never_stores_plaintext_dek() {
    let vault_token = "hvs.test-vault-secret-token";
    let vault_namespace = "prod-media";

    let stored_deks: Arc<Mutex<HashMap<String, String>>> = Arc::new(Mutex::new(HashMap::new()));
    let stored_deks_srv = Arc::clone(&stored_deks);

    let (base_url, requests) = spawn_mock_kms_server(move |method, path, headers, body| {
        assert_eq!(method, "POST");
        assert_eq!(
            headers.get("x-vault-token").map(String::as_str),
            Some("hvs.test-vault-secret-token")
        );
        assert_eq!(
            headers.get("x-vault-namespace").map(String::as_str),
            Some("prod-media")
        );

        if path == "/v1/transit/encrypt/stream-master" {
            let plaintext_b64 = body["plaintext"].as_str().expect("plaintext base64");
            let raw = BASE64_STANDARD.decode(plaintext_b64).unwrap();
            assert_eq!(raw.len(), 32, "DEK must be 32 bytes");
            let wrapped = format!(
                "vault:v1:wrapped-{}",
                stored_deks_srv.lock().unwrap().len() + 1
            );
            stored_deks_srv
                .lock()
                .unwrap()
                .insert(wrapped.clone(), plaintext_b64.to_string());
            (StatusCode::OK, json!({ "data": { "ciphertext": wrapped } }))
        } else if path == "/v1/transit/decrypt/stream-master" {
            let ct = body["ciphertext"].as_str().expect("ciphertext");
            match stored_deks_srv.lock().unwrap().get(ct) {
                Some(pt) => (StatusCode::OK, json!({ "data": { "plaintext": pt } })),
                None => (
                    StatusCode::BAD_REQUEST,
                    json!({ "errors": ["invalid ciphertext"] }),
                ),
            }
        } else {
            (StatusCode::NOT_FOUND, json!({ "errors": ["not found"] }))
        }
    })
    .await;

    let wrapper = VaultTransitKmsWrapper::new(
        &base_url,
        "transit",
        "stream-master",
        vault_token,
        Some(vault_namespace.to_string()),
        10,
        true,
    )
    .expect("construct VaultTransitKmsWrapper");

    let dbg = format!("{wrapper:?}");
    assert!(
        !dbg.contains(vault_token),
        "Vault token must never appear in Debug output: {dbg}"
    );
    assert!(dbg.contains("[redacted]"));

    let cipher = EnvelopeSecretCipher::new(wrapper);
    let plaintext = b"super-secret-r2-access-key-material";
    let context = "storage_profile:prod-r2";

    let sealed = cipher
        .encrypt(context, plaintext)
        .await
        .expect("encrypt via Vault Transit succeeds");

    assert_eq!(sealed.provider, "kms_envelope_aes_256_gcm");
    assert_eq!(sealed.algorithm, "AES-256-GCM");
    let wrapped_b64 = sealed
        .wrapped_dek_b64
        .as_deref()
        .expect("wrapped_dek_b64 must be present");
    let wrapped_bytes = BASE64_STANDARD.decode(wrapped_b64).unwrap();
    let wrapped_str = std::str::from_utf8(&wrapped_bytes).unwrap();
    assert!(
        wrapped_str.starts_with("vault:v1:"),
        "wrapped DEK should hold Vault ciphertext token, got {wrapped_str}"
    );

    // Ensure the raw plaintext DEK stored on the mock Vault side never appears in EncryptedSecret.
    let sealed_json = serde_json::to_string(&sealed).unwrap();
    let dek_b64 = stored_deks
        .lock()
        .unwrap()
        .get(wrapped_str)
        .unwrap()
        .clone();
    assert!(!sealed_json.contains(&dek_b64));
    assert!(!sealed_json.contains("super-secret-r2-access-key-material"));

    // Same cipher hits warm DEK cache populated by encrypt(); cold cipher exercises HTTP /decrypt.
    let opened = cipher
        .decrypt(context, &sealed)
        .await
        .expect("warm decrypt succeeds");
    assert_eq!(opened, plaintext);
    assert_eq!(requests.lock().unwrap().len(), 1);

    let cold_wrapper = VaultTransitKmsWrapper::new(
        &base_url,
        "transit",
        "stream-master",
        vault_token,
        Some(vault_namespace.to_string()),
        10,
        true,
    )
    .expect("construct cold VaultTransitKmsWrapper");
    let cold_cipher = EnvelopeSecretCipher::new(cold_wrapper);
    let cold_opened = cold_cipher
        .decrypt(context, &sealed)
        .await
        .expect("cold HTTP decrypt succeeds");
    assert_eq!(cold_opened, plaintext);

    // Wrong AAD context fails closed.
    assert!(cold_cipher
        .decrypt("storage_profile:other", &sealed)
        .await
        .is_err());

    // Tampered wrapped DEK fails closed.
    let mut tampered = sealed.clone();
    tampered.wrapped_dek_b64 = Some(BASE64_STANDARD.encode(b"vault:v1:tampered"));
    assert!(cold_cipher.decrypt(context, &tampered).await.is_err());

    assert_eq!(requests.lock().unwrap().len(), 4);
}

#[tokio::test]
async fn aws_kms_http_wrapper_signs_sigv4_and_roundtrips_envelope_secret() {
    let wrapped_to_dek: Arc<Mutex<HashMap<String, (String, String)>>> =
        Arc::new(Mutex::new(HashMap::new()));
    let wrapped_srv = Arc::clone(&wrapped_to_dek);

    let (base_url, requests) = spawn_mock_kms_server(move |method, path, headers, body| {
        assert_eq!(method, "POST");
        assert_eq!(path, "/");
        assert_eq!(
            headers.get("content-type").map(String::as_str),
            Some("application/x-amz-json-1.1")
        );
        let auth = headers
            .get("authorization")
            .expect("SigV4 authorization header");
        assert!(
            auth.starts_with("AWS4-HMAC-SHA256 Credential=AKIATESTEXAMPLE123/"),
            "unexpected auth header: {auth}"
        );
        assert!(auth.contains("/us-west-2/kms/aws4_request"));
        assert!(headers.contains_key("x-amz-date"));
        assert_eq!(
            headers.get("x-amz-security-token").map(String::as_str),
            Some("sess-tok-kms-test")
        );

        let target = headers
            .get("x-amz-target")
            .map(String::as_str)
            .unwrap_or_default();
        let enc_ctx = body["EncryptionContext"]["stream_context"]
            .as_str()
            .unwrap_or_default()
            .to_string();

        match target {
            "TrentService.GenerateDataKey" => {
                assert_eq!(body["KeySpec"].as_str(), Some("AES_256"));
                let dek = [0x42u8; 32];
                let dek_b64 = BASE64_STANDARD.encode(dek);
                let cipher_blob = b"aws-kms-opaque-ciphertext-blob-v1";
                let cipher_b64 = BASE64_STANDARD.encode(cipher_blob);
                wrapped_srv
                    .lock()
                    .unwrap()
                    .insert(cipher_b64.clone(), (dek_b64.clone(), enc_ctx));
                (
                    StatusCode::OK,
                    json!({
                        "KeyId": "arn:aws:kms:us-west-2:123456789012:key/mock-key",
                        "Plaintext": dek_b64,
                        "CiphertextBlob": cipher_b64,
                    }),
                )
            }
            "TrentService.Decrypt" => {
                assert_eq!(
                    body["KeyId"].as_str(),
                    Some("arn:aws:kms:us-west-2:123456789012:key/mock-key"),
                    "Decrypt must pin KeyId to configured key"
                );
                let blob_b64 = body["CiphertextBlob"].as_str().unwrap_or_default();
                match wrapped_srv.lock().unwrap().get(blob_b64) {
                    Some((dek_b64, expected_ctx)) if expected_ctx == &enc_ctx => (
                        StatusCode::OK,
                        json!({
                            "KeyId": "arn:aws:kms:us-west-2:123456789012:key/mock-key",
                            "Plaintext": dek_b64,
                        }),
                    ),
                    _ => (
                        StatusCode::BAD_REQUEST,
                        json!({ "__type": "InvalidCiphertextException", "message": "context mismatch" }),
                    ),
                }
            }
            other => (
                StatusCode::BAD_REQUEST,
                json!({ "message": format!("unexpected target {other}") }),
            ),
        }
    })
    .await;

    let creds = AwsKmsCredentials {
        access_key_id: "AKIATESTEXAMPLE123".into(),
        secret_access_key: "synthetic-secret-access-key-never-logged".into(),
        session_token: Some("sess-tok-kms-test".into()),
    };
    let creds_cold = AwsKmsCredentials {
        access_key_id: "AKIATESTEXAMPLE123".into(),
        secret_access_key: "synthetic-secret-access-key-never-logged".into(),
        session_token: Some("sess-tok-kms-test".into()),
    };
    let wrapper = AwsKmsHttpWrapper::new(
        Some(base_url.clone()),
        "us-west-2",
        "arn:aws:kms:us-west-2:123456789012:key/mock-key",
        creds,
        10,
        true,
    )
    .expect("construct AwsKmsHttpWrapper");

    let dbg = format!("{wrapper:?}");
    assert!(!dbg.contains("synthetic-secret-access-key-never-logged"));
    assert!(!dbg.contains("sess-tok-kms-test"));
    assert!(dbg.contains("[redacted]"));

    let cipher = EnvelopeSecretCipher::new(wrapper);
    let sealed = cipher
        .encrypt("auth_policy:jwt", b"hs256-signing-secret")
        .await
        .expect("encrypt via aws_kms_http");
    assert_eq!(
        sealed.key_id,
        "arn:aws:kms:us-west-2:123456789012:key/mock-key"
    );
    let opened = cipher
        .decrypt("auth_policy:jwt", &sealed)
        .await
        .expect("warm decrypt via aws_kms_http");
    assert_eq!(opened, b"hs256-signing-secret");
    assert_eq!(requests.lock().unwrap().len(), 1);

    let cold_wrapper = AwsKmsHttpWrapper::new(
        Some(base_url),
        "us-west-2",
        "arn:aws:kms:us-west-2:123456789012:key/mock-key",
        creds_cold,
        10,
        true,
    )
    .expect("construct cold AwsKmsHttpWrapper");
    let cold_cipher = EnvelopeSecretCipher::new(cold_wrapper);
    let cold_opened = cold_cipher
        .decrypt("auth_policy:jwt", &sealed)
        .await
        .expect("cold decrypt via aws_kms_http");
    assert_eq!(cold_opened, b"hs256-signing-secret");

    assert!(cold_cipher
        .decrypt("auth_policy:wrong", &sealed)
        .await
        .is_err());
    assert_eq!(requests.lock().unwrap().len(), 3);
}

#[tokio::test]
async fn kms_enforces_ssrf_guards_rejects_redirects_and_builds_from_config() {
    // Loopback blocked when allow_private_endpoints = false.
    let err = VaultTransitKmsWrapper::new(
        "http://127.0.0.1:8200",
        "transit",
        "key1",
        "tok",
        None,
        5,
        false,
    )
    .unwrap_err();
    assert!(err.to_string().contains("IP") || err.to_string().contains("private"));

    // Cloud IMDS blocked even when allow_private_endpoints = true.
    assert!(VaultTransitKmsWrapper::new(
        "http://169.254.169.254",
        "transit",
        "key1",
        "tok",
        None,
        5,
        true,
    )
    .is_err());

    // Redirect responses are never followed.
    let (redirect_url, _) =
        spawn_mock_kms_server(|_, _, _, _| (StatusCode::FOUND, json!({ "redirect": true }))).await;
    let wrapper =
        VaultTransitKmsWrapper::new(&redirect_url, "transit", "key1", "tok", None, 5, true)
            .unwrap();
    let cipher = EnvelopeSecretCipher::new(wrapper);
    assert!(cipher.encrypt("ctx", b"secret").await.is_err());

    // Config builder: local returns None; vault_transit builds a working SecretCipher.
    let mut cfg = AppConfig::default();
    assert!(build_kms_secret_cipher(&cfg.kms).unwrap().is_none());

    let (vault_url, _) = spawn_mock_kms_server(|_, path, _, body| {
        if path.ends_with("/encrypt/app-key") {
            let pt = body["plaintext"].as_str().unwrap();
            (
                StatusCode::OK,
                json!({ "data": { "ciphertext": format!("vault:v1:{pt}") } }),
            )
        } else {
            let ct = body["ciphertext"].as_str().unwrap();
            let pt = ct.strip_prefix("vault:v1:").unwrap_or("");
            (StatusCode::OK, json!({ "data": { "plaintext": pt } }))
        }
    })
    .await;

    cfg.kms = KmsConfig {
        provider: KmsProviderKind::VaultTransit,
        endpoint: Some(vault_url),
        key_id: Some("app-key".into()),
        vault_mount: "transit".into(),
        vault_token: Some("hvs.cfg-token".into()),
        vault_namespace: None,
        aws_region: None,
        timeout_secs: 5,
        allow_private_endpoints: true,
    };
    cfg.validate().expect("valid vault_transit config");

    let built = build_kms_secret_cipher(&cfg.kms)
        .unwrap()
        .expect("vault_transit builds cipher");
    assert_eq!(built.provider_name(), "kms_envelope_aes_256_gcm");
    let blob = built.encrypt("ctx:1", b"hello-kms").await.unwrap();
    assert_eq!(built.decrypt("ctx:1", &blob).await.unwrap(), b"hello-kms");
}

fn verify_sigv4_authorization(
    method: &str,
    canonical_uri: &str,
    headers: &HashMap<String, String>,
    body_bytes: &[u8],
    access_key: &str,
    secret_key: &str,
    region: &str,
) -> String {
    let amz_date = headers.get("x-amz-date").expect("x-amz-date").as_str();
    let date_stamp = &amz_date[..8];
    let payload_hash = hex::encode(Sha256::digest(body_bytes));
    let canonical_headers = format!(
        "content-type:{}\nhost:{}\nx-amz-date:{amz_date}\nx-amz-target:{}\n",
        headers.get("content-type").expect("content-type"),
        headers.get("host").expect("host"),
        headers.get("x-amz-target").expect("x-amz-target"),
    );
    let signed_headers = "content-type;host;x-amz-date;x-amz-target";
    let canonical_request = format!(
        "{method}\n{canonical_uri}\n\n{canonical_headers}\n{signed_headers}\n{payload_hash}"
    );
    let scope = format!("{date_stamp}/{region}/kms/aws4_request");
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}",
        hex::encode(Sha256::digest(canonical_request.as_bytes()))
    );

    let hmac_sha256 = |key: &[u8], data: &[u8]| -> Vec<u8> {
        let mut mac = Hmac::<Sha256>::new_from_slice(key).unwrap();
        mac.update(data);
        mac.finalize().into_bytes().to_vec()
    };
    let k_date = hmac_sha256(
        format!("AWS4{secret_key}").as_bytes(),
        date_stamp.as_bytes(),
    );
    let k_region = hmac_sha256(&k_date, region.as_bytes());
    let k_service = hmac_sha256(&k_region, b"kms");
    let k_signing = hmac_sha256(&k_service, b"aws4_request");
    let sig = hex::encode(hmac_sha256(&k_signing, string_to_sign.as_bytes()));
    format!(
        "AWS4-HMAC-SHA256 Credential={access_key}/{scope}, SignedHeaders={signed_headers}, Signature={sig}"
    )
}

#[tokio::test]
async fn aws_kms_http_signs_non_root_path_prefix_and_rejects_query_strings() {
    let access_key = "AKIATESTPREFIX123";
    let secret_key = "synthetic-secret-key-for-prefix-sigv4-test";
    let region = "eu-west-1";
    let dek_b64 = BASE64_STANDARD.encode([0x5Au8; 32]);
    let cipher_b64 = BASE64_STANDARD.encode(b"wrapped-custom-prefix-dek");

    let (base_url, requests) = spawn_mock_kms_server_raw(move |method, path, headers, raw_body| {
        assert_eq!(method, "POST");
        assert_eq!(path, "/custom-kms");

        let expected_auth = verify_sigv4_authorization(
            &method,
            "/custom-kms",
            &headers,
            &raw_body,
            access_key,
            secret_key,
            region,
        );
        assert_eq!(
            headers.get("authorization").map(String::as_str),
            Some(expected_auth.as_str()),
            "SigV4 Authorization must sign canonical URI /custom-kms"
        );

        let target = headers
            .get("x-amz-target")
            .map(String::as_str)
            .unwrap_or_default();
        match target {
            "TrentService.GenerateDataKey" => (
                StatusCode::OK,
                json!({
                    "KeyId": "alias/prefix-test",
                    "Plaintext": dek_b64,
                    "CiphertextBlob": cipher_b64,
                }),
            ),
            "TrentService.Decrypt" => (
                StatusCode::OK,
                json!({
                    "KeyId": "alias/prefix-test",
                    "Plaintext": dek_b64,
                }),
            ),
            other => (
                StatusCode::BAD_REQUEST,
                json!({ "message": format!("unexpected target {other}") }),
            ),
        }
    })
    .await;

    let creds = AwsKmsCredentials {
        access_key_id: access_key.into(),
        secret_access_key: secret_key.into(),
        session_token: None,
    };

    // Query strings on aws_kms_http endpoints must be rejected cleanly.
    let err = AwsKmsHttpWrapper::new(
        Some(format!("{base_url}/custom-kms?foo=bar")),
        region,
        "alias/prefix-test",
        creds.clone(),
        10,
        true,
    )
    .unwrap_err();
    assert!(
        err.to_string().contains("query string"),
        "expected query-string rejection, got: {err}"
    );

    let wrapper = AwsKmsHttpWrapper::new(
        Some(format!("{base_url}/custom-kms")),
        region,
        "alias/prefix-test",
        creds.clone(),
        10,
        true,
    )
    .expect("construct AwsKmsHttpWrapper with non-root path prefix");

    let cipher = EnvelopeSecretCipher::new(wrapper);
    let sealed = cipher
        .encrypt("tenant:prefix-test", b"prefix-secret-payload")
        .await
        .expect("encrypt against /custom-kms");
    let opened = cipher
        .decrypt("tenant:prefix-test", &sealed)
        .await
        .expect("warm decrypt against /custom-kms");
    assert_eq!(opened, b"prefix-secret-payload");
    assert_eq!(requests.lock().unwrap().len(), 1);

    let cold_wrapper = AwsKmsHttpWrapper::new(
        Some(format!("{base_url}/custom-kms")),
        region,
        "alias/prefix-test",
        creds,
        10,
        true,
    )
    .expect("construct cold AwsKmsHttpWrapper");
    let cold_opened = EnvelopeSecretCipher::new(cold_wrapper)
        .decrypt("tenant:prefix-test", &sealed)
        .await
        .expect("cold decrypt against /custom-kms");
    assert_eq!(cold_opened, b"prefix-secret-payload");
    assert_eq!(requests.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn cluster_list_profiles_does_not_decrypt_or_rebuild_operators() {
    use async_trait::async_trait;
    use chrono::Utc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use stream_core::{
        CoreResult, EncryptedSecret, MetadataStore, StorageBackendKind, StorageProfileRecord,
        StorageProfileRegistry, StorageResolver, TenantScope, UploadPartRecord, UploadSession,
        VideoAsset, VideoStatus,
    };
    use stream_storage::{ClusterStorageResolver, OpenDalStorage};

    struct CountingCipher {
        decrypt_calls: AtomicUsize,
    }
    #[async_trait]
    impl SecretCipher for CountingCipher {
        fn provider_name(&self) -> &'static str {
            "counting"
        }
        async fn encrypt(&self, _ctx: &str, pt: &[u8]) -> CoreResult<EncryptedSecret> {
            Ok(EncryptedSecret {
                provider: "test".into(),
                key_id: "k1".into(),
                algorithm: "test".into(),
                nonce_b64: String::new(),
                ciphertext_b64: BASE64_STANDARD.encode(pt),
                wrapped_dek_b64: None,
            })
        }
        async fn decrypt(&self, _ctx: &str, blob: &EncryptedSecret) -> CoreResult<Vec<u8>> {
            self.decrypt_calls.fetch_add(1, Ordering::SeqCst);
            Ok(BASE64_STANDARD.decode(&blob.ciphertext_b64).unwrap())
        }
    }

    struct StubMeta(Mutex<Vec<StorageProfileRecord>>);
    #[async_trait]
    impl MetadataStore for StubMeta {
        async fn list_storage_profiles(&self) -> CoreResult<Vec<StorageProfileRecord>> {
            Ok(self.0.lock().unwrap().clone())
        }
        async fn create_video(&self, _: &VideoAsset, _: &UploadSession) -> CoreResult<()> {
            unimplemented!()
        }
        async fn get_video(&self, _: &str) -> CoreResult<VideoAsset> {
            unimplemented!()
        }
        async fn list_videos(&self, _: u32, _: u32) -> CoreResult<Vec<VideoAsset>> {
            unimplemented!()
        }
        async fn transition_video_status(
            &self,
            _: &str,
            _: VideoStatus,
            _: Option<u8>,
            _: Option<&str>,
        ) -> CoreResult<()> {
            unimplemented!()
        }
        async fn set_video_metadata(
            &self,
            _: &str,
            _: f64,
            _: u32,
            _: u32,
            _: bool,
        ) -> CoreResult<()> {
            unimplemented!()
        }
        async fn save_renditions(&self, _: &str, _: &[stream_core::Rendition]) -> CoreResult<()> {
            unimplemented!()
        }
        async fn get_renditions(&self, _: &str) -> CoreResult<Vec<stream_core::Rendition>> {
            unimplemented!()
        }
        async fn get_upload_session(&self, _: &str) -> CoreResult<UploadSession> {
            unimplemented!()
        }
        async fn get_upload_by_video(&self, _: &str) -> CoreResult<Option<UploadSession>> {
            unimplemented!()
        }
        async fn update_upload_offset(
            &self,
            _: &str,
            _: u64,
            _: Option<chrono::DateTime<Utc>>,
        ) -> CoreResult<()> {
            unimplemented!()
        }
        async fn acquire_upload_writer(&self, _: &str, _: u64, _: &str, _: i64) -> CoreResult<()> {
            unimplemented!()
        }
        async fn renew_upload_writer(&self, _: &str, _: &str, _: i64) -> CoreResult<()> {
            unimplemented!()
        }
        async fn record_upload_chunk(
            &self,
            _: &str,
            _: &str,
            _: u64,
            _: u64,
            _: Option<&UploadPartRecord>,
        ) -> CoreResult<()> {
            unimplemented!()
        }
        async fn commit_upload_chunk_and_release(
            &self,
            _: &str,
            _: &str,
            _: u64,
            _: u64,
            _: Option<chrono::DateTime<Utc>>,
            _: Option<&UploadPartRecord>,
        ) -> CoreResult<()> {
            unimplemented!()
        }
        async fn release_upload_writer(&self, _: &str, _: &str) -> CoreResult<()> {
            unimplemented!()
        }
        async fn mark_upload_expired(&self, _: &str, _: &str) -> CoreResult<()> {
            unimplemented!()
        }
        async fn find_expired_uploads(
            &self,
            _: chrono::DateTime<Utc>,
            _: u32,
        ) -> CoreResult<Vec<UploadSession>> {
            unimplemented!()
        }
        async fn list_upload_parts(&self, _: &str) -> CoreResult<Vec<UploadPartRecord>> {
            unimplemented!()
        }
    }

    let now = Utc::now();
    let enc_blob = serde_json::to_string(&EncryptedSecret {
        provider: "test".into(),
        key_id: "k1".into(),
        algorithm: "test".into(),
        nonce_b64: String::new(),
        ciphertext_b64: BASE64_STANDARD.encode(b"secret-key-val"),
        wrapped_dek_b64: None,
    })
    .unwrap();
    let mk_profile = |id: &str| StorageProfileRecord {
        id: id.into(),
        tenant_id: None,
        provider: "s3".into(),
        config_json: format!(
            r#"{{"bucket":"b-{id}","region":"us-east-1","endpoint":"https://s3.us-east-1.amazonaws.com","access_key_id":"AKIA1234"}}"#
        ),
        encrypted_secrets_json: Some(enc_blob.clone()),
        is_default_upload: id == "p1",
        enabled: true,
        version: 1,
        last_verified_at: None,
        created_at: now,
        updated_at: now,
    };
    let mut corrupt = mk_profile("bad");
    corrupt.config_json = "{not valid json".into();

    let primary = OpenDalStorage::from_s3_credentials(
        "primary-b",
        "us-east-1",
        "https://s3.us-east-1.amazonaws.com",
        "AKIAPRIMARY",
        "SECRETPRIMARY",
        None,
    )
    .unwrap();
    let meta = Arc::new(StubMeta(Mutex::new(vec![
        mk_profile("p1"),
        mk_profile("p2"),
        mk_profile("p3"),
        corrupt,
    ])));
    let cipher = Arc::new(CountingCipher {
        decrypt_calls: AtomicUsize::new(0),
    });

    let resolver = ClusterStorageResolver::new(
        StorageBackendKind::S3,
        Arc::new(primary),
        meta,
        cipher.clone(),
        None,
        None,
        false,
        false,
    )
    .await
    .unwrap()
    .with_max_cached_backends(2);

    // Lazy loading: startup and list_profiles/sync_from_store perform 0 decrypts!
    assert_eq!(cipher.decrypt_calls.load(Ordering::SeqCst), 0);
    for _ in 0..10 {
        let listed = resolver
            .list_profiles(&TenantScope::default(), true)
            .await
            .unwrap();
        assert_eq!(listed.len(), 3);
    }
    assert_eq!(cipher.decrypt_calls.load(Ordering::SeqCst), 0);

    // Explicit sync_from_store on unchanged rows also performs 0 decrypts!
    resolver.sync_from_store().await.unwrap();
    assert_eq!(cipher.decrypt_calls.load(Ordering::SeqCst), 0);

    // First resolve("p1") lazily decrypts p1 once; repeated resolve("p1") hits LRU cache.
    assert!(resolver.resolve("p1").is_ok());
    assert!(resolver.resolve("p1").is_ok());
    assert_eq!(cipher.decrypt_calls.load(Ordering::SeqCst), 1);

    // Resolving p2 then p3 overflows max_cached_backends=2 and evicts p1!
    assert!(resolver.resolve("p2").is_ok());
    assert!(resolver.resolve("p3").is_ok());
    assert_eq!(cipher.decrypt_calls.load(Ordering::SeqCst), 3);

    assert!(resolver.resolve("p1").is_ok());
    assert_eq!(
        cipher.decrypt_calls.load(Ordering::SeqCst),
        4,
        "evicted p1 must be lazily decrypted again on next resolve"
    );
}

#[tokio::test]
async fn aws_kms_decrypt_rejects_mismatched_response_key_id() {
    use stream_storage::KmsKeyWrapper;

    let (base_url, _) = spawn_mock_kms_server(|_, _, headers, body| {
        let target = headers
            .get("x-amz-target")
            .map(String::as_str)
            .unwrap_or_default();
        match target {
            "TrentService.Decrypt" => {
                assert_eq!(
                    body["KeyId"].as_str(),
                    Some("arn:aws:kms:us-west-2:123456789012:key/expected-key")
                );
                (
                    StatusCode::OK,
                    json!({
                        "KeyId": "arn:aws:kms:us-west-2:123456789012:key/wrong-key",
                        "Plaintext": BASE64_STANDARD.encode([7u8; 32]),
                    }),
                )
            }
            _ => (StatusCode::BAD_REQUEST, json!({})),
        }
    })
    .await;

    let wrapper = AwsKmsHttpWrapper::new(
        Some(base_url),
        "us-west-2",
        "arn:aws:kms:us-west-2:123456789012:key/expected-key",
        AwsKmsCredentials {
            access_key_id: "AKIATEST123".into(),
            secret_access_key: "sec123".into(),
            session_token: None,
        },
        5,
        true,
    )
    .unwrap();
    let err = wrapper
        .decrypt_data_key("ctx", b"opaque-blob")
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("KeyId mismatch"),
        "expected KeyId mismatch error, got {err}"
    );
}
