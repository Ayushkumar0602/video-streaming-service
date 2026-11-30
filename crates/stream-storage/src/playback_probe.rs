//! Storage playback CORS and byte-range verification probe for direct edge/presigned delivery.

use std::time::Duration;

use bytes::Bytes;
use reqwest::header::{
    HeaderName, HeaderValue, ACCESS_CONTROL_ALLOW_ORIGIN, ACCESS_CONTROL_EXPOSE_HEADERS,
    ACCESS_CONTROL_REQUEST_HEADERS, ACCESS_CONTROL_REQUEST_METHOD, ORIGIN, RANGE,
};
use reqwest::Method;
use stream_core::{
    new_id, validate_webhook_target_url, CoreError, CoreResult, EdgeUrlSigner, PlaybackProbeReport,
    StorageBackend,
};
use tracing::warn;

use crate::ssrf::build_ssrf_safe_http_client;

const PROBE_TIMEOUT: Duration = Duration::from_secs(10);
const DEFAULT_PROBE_ORIGIN: &str = "http://localhost:8080";

/// Verifies whether direct segment playback (`OPTIONS` preflight + `GET Range: bytes=0-15` + CORS
/// response headers) succeeds against `storage` for the requested browser `origin`.
///
/// Always cleans up the temporary 64-byte probe object via [`StorageBackend::delete_prefix`]
/// regardless of whether URL signing or HTTP checks fail.
pub async fn probe_storage_playback_cors(
    storage: &dyn StorageBackend,
    url_signer: Option<&dyn EdgeUrlSigner>,
    profile_id: &str,
    redirect_enabled: bool,
    origin: &str,
    allow_private_urls: bool,
) -> CoreResult<PlaybackProbeReport> {
    let effective_origin = normalize_origin(origin)?;

    if profile_id.eq_ignore_ascii_case("local")
        || storage
            .local_file_path("_healthcheck/cors-probe-check.bin")
            .is_some()
    {
        return Ok(proxy_report(
            profile_id,
            "Local storage proxies media segments through the API server with its own CORS headers; bucket CORS configuration is not required.",
        ));
    }

    if !redirect_enabled {
        return Ok(proxy_report(
            profile_id,
            "Segment redirection is disabled (storage.redirect_segments_to_public_url = false); the API server proxies segments directly with its own CORS headers.",
        ));
    }

    let probe_key = format!("_healthcheck/cors-probe-{}.bin", new_id());
    let payload = Bytes::from(vec![b'P'; 64]);
    storage.put_bytes(&probe_key, payload).await?;

    let result = probe_remote_object_cors(
        storage,
        url_signer,
        profile_id,
        &probe_key,
        &effective_origin,
        allow_private_urls,
    )
    .await;

    if let Err(err) = storage.delete_prefix(&probe_key).await {
        warn!(
            profile_id = %profile_id,
            key = %probe_key,
            error = %err,
            "failed to clean up playback CORS probe object"
        );
    }

    result
}

async fn probe_remote_object_cors(
    storage: &dyn StorageBackend,
    url_signer: Option<&dyn EdgeUrlSigner>,
    profile_id: &str,
    probe_key: &str,
    origin: &str,
    allow_private_urls: bool,
) -> CoreResult<PlaybackProbeReport> {
    let resolved = resolve_probe_url(storage, url_signer, probe_key).await?;
    let Some((probe_url, delivery_mode)) = resolved else {
        return Ok(proxy_report(
            profile_id,
            "Storage backend does not expose a public_base_url or presigned GET URL; the API server proxies segments directly with its own CORS headers.",
        ));
    };

    validate_webhook_target_url("playback_probe.url", &probe_url, allow_private_urls)?;
    let client = build_ssrf_safe_http_client(Some(PROBE_TIMEOUT), allow_private_urls)?;

    let origin_header = HeaderValue::from_str(origin)
        .map_err(|err| CoreError::Validation(format!("invalid probe Origin header: {err}")))?;

    let options_resp = client
        .request(Method::OPTIONS, &probe_url)
        .header(ORIGIN, origin_header.clone())
        .header(ACCESS_CONTROL_REQUEST_METHOD, "GET")
        .header(ACCESS_CONTROL_REQUEST_HEADERS, "range")
        .send()
        .await
        .map_err(|err| {
            CoreError::Storage(format!("playback probe OPTIONS request failed: {err}"))
        })?;
    let options_status = Some(options_resp.status().as_u16());
    let options_allow_origin =
        header_to_trimmed_string(options_resp.headers(), ACCESS_CONTROL_ALLOW_ORIGIN);
    drop(options_resp);

    let get_resp = client
        .get(&probe_url)
        .header(ORIGIN, origin_header)
        .header(RANGE, "bytes=0-15")
        .send()
        .await
        .map_err(|err| {
            CoreError::Storage(format!("playback probe GET Range request failed: {err}"))
        })?;

    let range_status = Some(get_resp.status().as_u16());
    let cors_allow_origin =
        header_to_trimmed_string(get_resp.headers(), ACCESS_CONTROL_ALLOW_ORIGIN);
    let cors_expose_headers =
        header_to_trimmed_string(get_resp.headers(), ACCESS_CONTROL_EXPOSE_HEADERS);
    drop(get_resp);

    Ok(evaluate_probe_response(
        profile_id,
        delivery_mode,
        origin,
        options_status,
        options_allow_origin,
        range_status,
        cors_allow_origin,
        cors_expose_headers,
    ))
}

async fn resolve_probe_url(
    storage: &dyn StorageBackend,
    url_signer: Option<&dyn EdgeUrlSigner>,
    probe_key: &str,
) -> CoreResult<Option<(String, &'static str)>> {
    if let Some(signer) = url_signer {
        if let Some(raw_url) = storage.public_url(probe_key) {
            let signed = signer.sign_url(&raw_url, 120).await?;
            let mode = if signer.is_per_request_signed() {
                "cdn_signed"
            } else {
                "redirect"
            };
            return Ok(Some((signed, mode)));
        }
        if let Some(presigned) = storage.presign_get(probe_key, 120).await? {
            return Ok(Some((presigned, "redirect")));
        }
        return Ok(None);
    }

    if let Some(presigned) = storage.presign_get(probe_key, 120).await? {
        return Ok(Some((presigned, "redirect")));
    }
    if let Some(raw_url) = storage.public_url(probe_key) {
        return Ok(Some((raw_url, "redirect")));
    }
    Ok(None)
}

fn origin_allowed_for(header_val: Option<&str>, origin: &str) -> bool {
    header_val.is_some_and(|val| val == "*" || val.eq_ignore_ascii_case(origin))
}

#[allow(clippy::too_many_arguments)]
fn evaluate_probe_response(
    profile_id: &str,
    delivery_mode: &str,
    origin: &str,
    options_status: Option<u16>,
    options_allow_origin: Option<String>,
    range_status: Option<u16>,
    cors_allow_origin: Option<String>,
    cors_expose_headers: Option<String>,
) -> PlaybackProbeReport {
    let mut issues = Vec::new();

    if let Some(status) = options_status {
        if !(200..300).contains(&status) {
            issues.push(format!(
                "CORS preflight OPTIONS returned HTTP {status} (expected 200 or 204)."
            ));
        } else if !origin_allowed_for(options_allow_origin.as_deref(), origin) {
            issues.push(format!(
                "CORS preflight OPTIONS returned HTTP {status} without Access-Control-Allow-Origin allowing '{origin}'."
            ));
        }
    }

    match range_status {
        Some(206) => {}
        Some(200) => {
            // Small objects may occasionally be served as 200 OK by some CDNs/mocks; still verify CORS headers.
        }
        Some(status) => {
            issues.push(format!(
                "GET Range request returned HTTP {status} (expected 206 Partial Content)."
            ));
        }
        None => {
            issues.push("GET Range request did not return an HTTP status.".to_string());
        }
    }

    if !origin_allowed_for(cors_allow_origin.as_deref(), origin) {
        match cors_allow_origin.as_deref() {
            Some(actual) => issues.push(format!(
                "Access-Control-Allow-Origin '{actual}' does not allow requested origin '{origin}'."
            )),
            None => issues.push(format!(
                "Missing Access-Control-Allow-Origin header for origin '{origin}'."
            )),
        }
    }

    let expose_tokens: Vec<&str> = cors_expose_headers
        .as_deref()
        .unwrap_or("")
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect();
    let has_content_range = expose_tokens
        .iter()
        .any(|h| h.eq_ignore_ascii_case("content-range") || *h == "*");
    if !has_content_range {
        issues.push(
            "Access-Control-Expose-Headers does not include 'Content-Range' (required by HLS.js/dash.js for CMAF byte-range playback)."
                .to_string(),
        );
    }

    let ok = issues.is_empty();
    let (remediation, suggested_cors_json) = if ok {
        let mut advisory = Vec::new();
        let has_accept_ranges = expose_tokens
            .iter()
            .any(|h| h.eq_ignore_ascii_case("accept-ranges") || *h == "*");
        let has_etag = expose_tokens
            .iter()
            .any(|h| h.eq_ignore_ascii_case("etag") || *h == "*");
        if !has_accept_ranges || !has_etag {
            advisory.push(
                "CORS playback check passed; consider also exposing Accept-Ranges and ETag in Access-Control-Expose-Headers."
                    .to_string(),
            );
        }
        if range_status == Some(200) {
            advisory.push(
                "Origin returned 200 OK instead of 206 Partial Content for the 64-byte probe; ensure byte-range requests return 206 for media segments."
                    .to_string(),
            );
        }
        let rem = if advisory.is_empty() {
            None
        } else {
            Some(advisory.join(" "))
        };
        (rem, None)
    } else {
        let msg = format!(
            "{} Configure the bucket/CDN CORS policy using suggested_cors_json (including AllowedOrigins, AllowedHeaders: [\"*\", \"Range\"], and ExposeHeaders: [\"ETag\", \"Content-Range\", \"Accept-Ranges\", \"Content-Length\"]), or disable direct redirects by setting storage.redirect_segments_to_public_url = false.",
            issues.join(" ")
        );
        (Some(msg), Some(build_suggested_cors_json(origin)))
    };

    PlaybackProbeReport {
        ok,
        profile_id: profile_id.to_string(),
        delivery_mode: delivery_mode.to_string(),
        presign_ok: true,
        options_status,
        range_status,
        cors_allow_origin,
        cors_expose_headers,
        remediation,
        suggested_cors_json,
    }
}

fn proxy_report(profile_id: &str, explanation: &str) -> PlaybackProbeReport {
    PlaybackProbeReport {
        ok: true,
        profile_id: profile_id.to_string(),
        delivery_mode: "proxy".to_string(),
        presign_ok: false,
        options_status: None,
        range_status: None,
        cors_allow_origin: None,
        cors_expose_headers: None,
        remediation: Some(explanation.to_string()),
        suggested_cors_json: None,
    }
}

fn build_suggested_cors_json(origin: &str) -> serde_json::Value {
    serde_json::json!([
        {
            "AllowedOrigins": [origin],
            "AllowedMethods": ["GET", "HEAD", "PUT", "OPTIONS"],
            "AllowedHeaders": ["*", "Range"],
            "ExposeHeaders": ["ETag", "Content-Range", "Accept-Ranges", "Content-Length"],
            "MaxAgeSeconds": 3600
        }
    ])
}

fn normalize_origin(raw: &str) -> CoreResult<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(DEFAULT_PROBE_ORIGIN.to_string());
    }
    if trimmed.bytes().any(|b| b.is_ascii_control()) {
        return Err(CoreError::Validation(
            "origin must not contain control characters".into(),
        ));
    }
    if !(trimmed.starts_with("http://") || trimmed.starts_with("https://")) {
        return Err(CoreError::Validation(format!(
            "origin must start with 'http://' or 'https://': '{trimmed}'"
        )));
    }
    Ok(trimmed.trim_end_matches('/').to_string())
}

fn header_to_trimmed_string(
    headers: &reqwest::header::HeaderMap,
    name: HeaderName,
) -> Option<String> {
    headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::ops::RangeInclusive;
    use std::sync::{Arc, Mutex};

    use async_trait::async_trait;
    use bytes::Bytes;
    use http_body_util::Full;
    use hyper::server::conn::http1;
    use hyper::service::service_fn;
    use hyper::{Method, Request, Response, StatusCode};
    use hyper_util::rt::TokioIo;
    use stream_core::{BoxAsyncRead, ByteStream, ObjectMeta, UploadHandle};
    use tokio::net::TcpListener;

    use super::*;
    use crate::CloudflareHmacSigner;

    struct MockPublicUrlBackend {
        base_url: String,
        objects: Arc<Mutex<BTreeMap<String, Bytes>>>,
    }

    #[async_trait]
    impl StorageBackend for MockPublicUrlBackend {
        async fn put_stream(&self, _key: &str, _reader: BoxAsyncRead) -> CoreResult<u64> {
            unimplemented!()
        }

        async fn put_bytes(&self, key: &str, bytes: Bytes) -> CoreResult<()> {
            self.objects.lock().unwrap().insert(key.to_string(), bytes);
            Ok(())
        }

        async fn open_read(
            &self,
            _key: &str,
            _range: Option<RangeInclusive<u64>>,
        ) -> CoreResult<ByteStream> {
            unimplemented!()
        }

        async fn stat(&self, _key: &str) -> CoreResult<ObjectMeta> {
            unimplemented!()
        }

        async fn delete_prefix(&self, prefix: &str) -> CoreResult<()> {
            self.objects.lock().unwrap().remove(prefix);
            Ok(())
        }

        async fn init_upload(
            &self,
            _upload_id: &str,
            _target_key: &str,
        ) -> CoreResult<UploadHandle> {
            unimplemented!()
        }

        async fn append_upload_chunk(
            &self,
            _handle: &UploadHandle,
            _offset: u64,
            _reader: BoxAsyncRead,
        ) -> CoreResult<u64> {
            unimplemented!()
        }

        async fn copy_object(&self, _src_key: &str, _dst_key: &str) -> CoreResult<()> {
            unimplemented!()
        }

        async fn finalize_upload(
            &self,
            _handle: &UploadHandle,
            _target_key: &str,
        ) -> CoreResult<()> {
            unimplemented!()
        }

        async fn abort_upload(&self, _handle: &UploadHandle) -> CoreResult<()> {
            unimplemented!()
        }

        fn public_url(&self, key: &str) -> Option<String> {
            Some(format!("{}/{key}", self.base_url.trim_end_matches('/')))
        }
    }

    #[tokio::test]
    async fn cdn_signed_probe_verifies_hmac_url_and_cleans_up_on_ssrf_block() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let saw_sig = Arc::new(Mutex::new(false));
        let saw_sig_srv = Arc::clone(&saw_sig);

        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let saw_sig_conn = Arc::clone(&saw_sig_srv);
                tokio::spawn(async move {
                    let io = TokioIo::new(stream);
                    let _ = http1::Builder::new()
                        .serve_connection(
                            io,
                            service_fn(move |req: Request<hyper::body::Incoming>| {
                                let saw_sig_req = Arc::clone(&saw_sig_conn);
                                async move {
                                    let query = req.uri().query().unwrap_or("");
                                    if query.contains("exp=") && query.contains("sig=") {
                                        *saw_sig_req.lock().unwrap() = true;
                                    }
                                    if req.method() == Method::OPTIONS {
                                        return Ok::<_, hyper::Error>(
                                            Response::builder()
                                                .status(StatusCode::NO_CONTENT)
                                                .header("access-control-allow-origin", "*")
                                                .body(Full::new(Bytes::new()))
                                                .unwrap(),
                                        );
                                    }
                                    Ok::<_, hyper::Error>(
                                        Response::builder()
                                            .status(StatusCode::PARTIAL_CONTENT)
                                            .header("access-control-allow-origin", "*")
                                            .header(
                                                "access-control-expose-headers",
                                                "Content-Range, Accept-Ranges, ETag",
                                            )
                                            .header("content-range", "bytes 0-15/64")
                                            .body(Full::new(Bytes::from_static(
                                                b"0123456789abcdef",
                                            )))
                                            .unwrap(),
                                    )
                                }
                            }),
                        )
                        .await;
                });
            }
        });

        let objects = Arc::new(Mutex::new(BTreeMap::new()));
        let backend = MockPublicUrlBackend {
            base_url: format!("http://{addr}"),
            objects: Arc::clone(&objects),
        };
        let signer = CloudflareHmacSigner::new(b"0123456789abcdef0123456789abcdef").unwrap();

        // SSRF guard rejects loopback when allow_private_urls = false AND still cleans up probe key!
        let err = probe_storage_playback_cors(
            &backend,
            Some(&signer),
            "r2_cdn",
            true,
            "https://app.example.com",
            false,
        )
        .await
        .unwrap_err();
        assert!(matches!(err, CoreError::Validation(_)));
        assert!(objects.lock().unwrap().is_empty());

        // With allow_private_urls = true, signed CDN probe passes and cleans up.
        let report = probe_storage_playback_cors(
            &backend,
            Some(&signer),
            "r2_cdn",
            true,
            "https://app.example.com",
            true,
        )
        .await
        .unwrap();
        assert!(report.ok);
        assert_eq!(report.delivery_mode, "cdn_signed");
        assert!(report.presign_ok);
        assert_eq!(report.options_status, Some(204));
        assert_eq!(report.range_status, Some(206));
        assert_eq!(report.cors_allow_origin.as_deref(), Some("*"));
        assert!(*saw_sig.lock().unwrap());
        assert!(objects.lock().unwrap().is_empty());
    }
}
