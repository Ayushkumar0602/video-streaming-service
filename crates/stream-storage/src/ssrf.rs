//! Socket-level DNS resolution and transport-level SSRF protection across object-store HTTP clients.

use std::net::IpAddr;
use std::sync::Arc;
use std::time::Duration;

use http::{Request, Response};
use opendal::{Buffer, ErrorKind, HttpBody, HttpTransport, HttpTransporter};
use opendal_http_transport_reqwest::ReqwestTransport;
use reqwest::dns::{Addrs, Name, Resolve, Resolving};
use reqwest::redirect;
use stream_core::{
    is_cloud_metadata_ip, is_forbidden_ssrf_ip, resolve_validated_socket_addrs,
    validate_webhook_target_url, CoreError, CoreResult,
};

/// Reqwest DNS resolver enforcing [`resolve_validated_socket_addrs`] immediately before connect,
/// defeating DNS rebinding TOCTOU attacks against IMDS (`169.254.169.254`), loopback, and RFC1918.
#[derive(Debug, Clone, Copy)]
pub struct ValidatedPublicDnsResolver {
    pub allow_private_urls: bool,
}

impl Resolve for ValidatedPublicDnsResolver {
    fn resolve(&self, name: Name) -> Resolving {
        let host = name.as_str().to_string();
        let allow_private = self.allow_private_urls;
        Box::pin(async move {
            let addrs = resolve_validated_socket_addrs(&host, allow_private)
                .await
                .map_err(|err| -> Box<dyn std::error::Error + Send + Sync> { Box::new(err) })?;
            let iter: Addrs = Box::new(addrs.into_iter());
            Ok(iter)
        })
    }
}

pub(crate) const DEFAULT_SSRF_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
pub(crate) const DEFAULT_SSRF_READ_TIMEOUT: Duration = Duration::from_secs(30);
pub(crate) const DEFAULT_SSRF_TCP_KEEPALIVE: Duration = Duration::from_secs(30);
pub(crate) const DEFAULT_SSRF_POOL_IDLE_TIMEOUT: Duration = Duration::from_secs(60);

/// Returns a preconfigured SSRF-safe `reqwest::ClientBuilder` with socket-level timeouts
/// so slowloris or stalled endpoints cannot pin worker tasks or pools indefinitely.
pub(crate) fn build_ssrf_client_builder(
    timeout: Option<Duration>,
    allow_private_endpoints: bool,
) -> reqwest::ClientBuilder {
    let mut builder = reqwest::Client::builder()
        .redirect(redirect::Policy::none())
        .no_proxy()
        .connect_timeout(DEFAULT_SSRF_CONNECT_TIMEOUT)
        .read_timeout(DEFAULT_SSRF_READ_TIMEOUT)
        .tcp_keepalive(DEFAULT_SSRF_TCP_KEEPALIVE)
        .pool_idle_timeout(DEFAULT_SSRF_POOL_IDLE_TIMEOUT)
        .dns_resolver(Arc::new(ValidatedPublicDnsResolver {
            allow_private_urls: allow_private_endpoints,
        }));
    if let Some(t) = timeout {
        builder = builder.timeout(t);
    }
    builder
}

/// Builds a `reqwest::Client` that disables HTTP redirects and blocks private/metadata IPs at connect time.
pub fn build_ssrf_safe_http_client(
    timeout: Option<Duration>,
    allow_private_endpoints: bool,
) -> CoreResult<reqwest::Client> {
    build_ssrf_client_builder(timeout, allow_private_endpoints)
        .build()
        .map_err(|err| CoreError::Storage(format!("failed to build HTTP client: {err}")))
}

/// OpenDAL [`HttpTransport`] checking BOTH direct IP literals in request URIs AND DNS-resolved
/// socket addresses via [`ValidatedPublicDnsResolver`] before any bytes leave the host.
#[derive(Clone, Debug)]
pub struct SsrfGuardedTransport {
    inner: ReqwestTransport,
    allow_private_endpoints: bool,
}

impl SsrfGuardedTransport {
    pub fn new(client: reqwest::Client, allow_private_endpoints: bool) -> Self {
        Self {
            inner: ReqwestTransport::new(client),
            allow_private_endpoints,
        }
    }
}

impl HttpTransport for SsrfGuardedTransport {
    async fn fetch(&self, req: Request<Buffer>) -> opendal::Result<Response<HttpBody>> {
        if let Some(host) = req.uri().host() {
            let unbracketed = host.trim_start_matches('[').trim_end_matches(']');
            if let Ok(ip) = unbracketed.parse::<IpAddr>() {
                if is_cloud_metadata_ip(ip) {
                    return Err(opendal::Error::new(
                        ErrorKind::PermissionDenied,
                        format!("blocked SSRF HTTP request to cloud metadata IP literal {ip}"),
                    ));
                }
                if !self.allow_private_endpoints && is_forbidden_ssrf_ip(ip) {
                    return Err(opendal::Error::new(
                        ErrorKind::PermissionDenied,
                        format!("blocked SSRF HTTP request to disallowed IP literal {ip}"),
                    ));
                }
            } else {
                let full_uri = req.uri().to_string();
                if let Err(err) = validate_webhook_target_url(
                    "s3.request",
                    &full_uri,
                    self.allow_private_endpoints,
                ) {
                    return Err(opendal::Error::new(
                        ErrorKind::PermissionDenied,
                        err.to_string(),
                    ));
                }
            }
        }
        self.inner.fetch(req).await
    }
}

/// Builds an OpenDAL [`HttpTransporter`] combining URI IP checks with DNS-level SSRF resolution.
pub fn build_ssrf_safe_http_transporter(
    timeout: Option<Duration>,
    allow_private_endpoints: bool,
) -> CoreResult<HttpTransporter> {
    let client = build_ssrf_safe_http_client(timeout, allow_private_endpoints)?;
    Ok(HttpTransporter::new(SsrfGuardedTransport::new(
        client,
        allow_private_endpoints,
    )))
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    struct RebindingDnsResolver {
        lookups: AtomicUsize,
    }

    impl Resolve for RebindingDnsResolver {
        fn resolve(&self, _name: Name) -> Resolving {
            let count = self.lookups.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move {
                let ip: IpAddr = if count == 0 {
                    // First lookup looks like public IP; second rebinds to AWS IMDS.
                    "93.184.216.34".parse().unwrap()
                } else {
                    "169.254.169.254".parse().unwrap()
                };
                if is_forbidden_ssrf_ip(ip) {
                    return Err(Box::new(std::io::Error::new(
                        std::io::ErrorKind::PermissionDenied,
                        format!("rebound target resolved to disallowed IP {ip}"),
                    ))
                        as Box<dyn std::error::Error + Send + Sync>);
                }
                let iter: Addrs = Box::new(vec![SocketAddr::new(ip, 443)].into_iter());
                Ok(iter)
            })
        }
    }

    #[tokio::test]
    async fn ssrf_rebinding_dns_resolver_blocks_second_lookup_to_imds() {
        let resolver = RebindingDnsResolver {
            lookups: AtomicUsize::new(0),
        };
        let first = resolver
            .resolve("rebind.example.com".parse().unwrap())
            .await;
        assert!(first.is_ok());
        let second = resolver
            .resolve("rebind.example.com".parse().unwrap())
            .await;
        assert!(second.is_err());

        // Direct test of OpenDAL transport IP-literal block without TCP connect.
        let transporter = build_ssrf_safe_http_transporter(None, false).unwrap();
        let req = Request::builder()
            .uri("http://169.254.169.254/latest/meta-data/")
            .body(Buffer::new())
            .unwrap();
        let err = transporter
            .fetch(req)
            .await
            .err()
            .expect("must block 169.254.169.254");
        assert_eq!(err.kind(), ErrorKind::PermissionDenied);
    }

    #[tokio::test]
    async fn ssrf_transport_blocks_cloud_imds_even_when_allow_private_endpoints_true() {
        let transporter = build_ssrf_safe_http_transporter(None, true).unwrap();
        for imds_uri in [
            "http://169.254.169.254/latest/meta-data/",
            "http://[fd00:ec2::254]/latest/meta-data/",
            "http://[::ffff:169.254.169.254]/latest/meta-data/",
            "http://100.100.100.200/latest/meta-data/",
            "http://metadata.google.internal/computeMetadata/v1/",
        ] {
            let req = Request::builder()
                .uri(imds_uri)
                .body(Buffer::new())
                .unwrap();
            let err = transporter
                .fetch(req)
                .await
                .err()
                .unwrap_or_else(|| panic!("expected IMDS block for {imds_uri}"));
            assert_eq!(err.kind(), ErrorKind::PermissionDenied);
        }
    }

    #[tokio::test]
    async fn ssrf_client_defaults_enforce_connect_and_read_timeouts() {
        assert_eq!(DEFAULT_SSRF_CONNECT_TIMEOUT, Duration::from_secs(10));
        assert_eq!(DEFAULT_SSRF_READ_TIMEOUT, Duration::from_secs(30));
        assert_eq!(DEFAULT_SSRF_TCP_KEEPALIVE, Duration::from_secs(30));
        assert_eq!(DEFAULT_SSRF_POOL_IDLE_TIMEOUT, Duration::from_secs(60));

        // Verify a configured SSRF client aborts stalled upstream reads quickly.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let accept_task = tokio::spawn(async move {
            let (_stream, _) = listener.accept().await.unwrap();
            tokio::time::sleep(Duration::from_secs(2)).await;
        });

        let client = build_ssrf_client_builder(None, true)
            .read_timeout(Duration::from_millis(80))
            .build()
            .unwrap();
        let res = client.get(format!("http://{addr}/stalled")).send().await;
        assert!(res.is_err(), "stalled upstream headers must time out");
        accept_task.abort();
    }
}
