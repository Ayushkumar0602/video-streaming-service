//! Pluggable, vendor-independent compute dispatch adapters implementing [`stream_core::ComputeExecutor`].

pub mod ecs;
pub mod http_webhook;
pub mod kubernetes;

use std::sync::Arc;
use std::time::Duration;

use stream_core::{CoreError, CoreResult};

use crate::webhook::SsrfSafeDnsResolver;

pub use ecs::{AwsSigV4Config, EcsTaskExecutor, EcsTaskRuntimeConfig};
pub use http_webhook::ExternalWebhookExecutor;
pub use kubernetes::{KubernetesJobExecutor, KubernetesJobTemplate, KubernetesTokenSource};

pub(crate) fn build_compute_http_client(
    allow_private_endpoints: bool,
    ca_cert_pem: Option<&str>,
) -> CoreResult<reqwest::Client> {
    build_compute_http_client_with_timeout(allow_private_endpoints, ca_cert_pem, 15)
}

pub(crate) fn build_compute_http_client_with_timeout(
    allow_private_endpoints: bool,
    ca_cert_pem: Option<&str>,
    timeout_secs: u64,
) -> CoreResult<reqwest::Client> {
    let mut builder = reqwest::Client::builder()
        .timeout(Duration::from_secs(timeout_secs.max(1)))
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .dns_resolver(Arc::new(SsrfSafeDnsResolver {
            allow_private: allow_private_endpoints,
        }));
    if let Some(pem) = ca_cert_pem.map(str::trim).filter(|s| !s.is_empty()) {
        let certs = reqwest::Certificate::from_pem_bundle(pem.as_bytes()).map_err(|err| {
            CoreError::Validation(format!("invalid compute TLS CA PEM certificate: {err}"))
        })?;
        if certs.is_empty() {
            return Err(CoreError::Validation(
                "invalid compute TLS CA PEM certificate: no PEM certificates found".into(),
            ));
        }
        for cert in certs {
            builder = builder.add_root_certificate(cert);
        }
    }
    builder
        .build()
        .map_err(|err| CoreError::External(format!("failed building http client: {err}")))
}

#[cfg(test)]
pub(crate) mod test_support {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio::sync::oneshot;

    #[derive(Debug, Clone)]
    pub(crate) struct CapturedHttpRequest {
        pub headers: Vec<(String, String)>,
        pub body: String,
    }

    pub(crate) async fn spawn_mock_http_server(
        status_line: &'static str,
        response_body: &'static str,
    ) -> (String, oneshot::Receiver<CapturedHttpRequest>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, rx) = oneshot::channel();
        tokio::spawn(async move {
            if let Ok((mut stream, _)) = listener.accept().await {
                let mut buf = Vec::with_capacity(8192);
                let mut tmp = [0u8; 4096];
                let mut header_end = None;
                let mut content_len = 0usize;
                loop {
                    let n = stream.read(&mut tmp).await.unwrap_or(0);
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
                let end = header_end.unwrap_or(buf.len());
                let hdr_str = String::from_utf8_lossy(&buf[..end]).to_string();
                let headers = hdr_str
                    .lines()
                    .skip(1)
                    .filter_map(|l| l.split_once(':'))
                    .map(|(k, v)| (k.trim().to_ascii_lowercase(), v.trim().to_string()))
                    .collect();
                let body = String::from_utf8_lossy(&buf[end..]).to_string();
                let _ = tx.send(CapturedHttpRequest { headers, body });

                let resp = format!(
                    "HTTP/1.1 {status_line}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response_body}",
                    response_body.len()
                );
                let _ = stream.write_all(resp.as_bytes()).await;
            }
        });
        (format!("http://{addr}"), rx)
    }
}
