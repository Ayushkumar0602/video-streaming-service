//! Pluggable external message-broker push/pop adapters (`HttpQueueBridgeBroker`, `RedisStreamsBroker`)
//! backed by durable SQL lease CAS so duplicate broker deliveries never cause double-transcoding.

use std::collections::{HashMap, VecDeque};
#[cfg(any(feature = "redis-queue", feature = "http-bridge"))]
use std::fmt;
#[cfg(feature = "redis-queue")]
use std::pin::Pin;
#[cfg(feature = "redis-queue")]
use std::sync::OnceLock;
use std::sync::{Arc, Mutex as StdMutex};
#[cfg(feature = "redis-queue")]
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
#[cfg(feature = "http-bridge")]
use reqwest::dns::{Addrs, Name, Resolve, Resolving};
#[cfg(feature = "http-bridge")]
use reqwest::redirect;
use serde::{Deserialize, Serialize};
#[cfg(any(feature = "redis-queue", feature = "http-bridge", test))]
use stream_core::CoreError;
#[cfg(all(feature = "redis-queue", not(feature = "http-bridge")))]
use stream_core::QueueConfig;
#[cfg(feature = "http-bridge")]
use stream_core::{resolve_validated_socket_addrs, validate_webhook_target_url, QueueConfig};
use stream_core::{
    ChunkFanoutItem, CoreResult, ExpiredLeaseSweepReport, HeartbeatOutcome, JobQueue, TranscodeJob,
};
#[cfg(feature = "redis-queue")]
use tokio::io::{
    AsyncBufRead, AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader,
    ReadBuf,
};
#[cfg(feature = "redis-queue")]
use tokio::net::TcpStream;
#[cfg(feature = "redis-queue")]
use tokio::sync::mpsc;
use tokio::sync::Notify;
#[cfg(feature = "redis-queue")]
use tokio_util::sync::CancellationToken;

#[cfg(feature = "redis-queue")]
const MAX_RESP_LINE_BYTES: usize = 64 * 1024;
#[cfg(feature = "redis-queue")]
const MAX_RESP_BULK_BYTES: usize = 16 * 1024 * 1024;
#[cfg(feature = "redis-queue")]
const MAX_RESP_ARRAY_LEN: usize = 100_000;
#[cfg(feature = "redis-queue")]
const MAX_RESP_DEPTH: usize = 16;

/// Notification envelope exchanged with external queue brokers (`RedisStreamsBroker`, `HttpQueueBridgeBroker`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BrokerJobMessage {
    pub job_id: String,
    #[serde(default)]
    pub video_id: String,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        alias = "receipt",
        alias = "ack_id"
    )]
    pub receipt_handle: Option<String>,
}

impl BrokerJobMessage {
    /// Creates a new broker message without an assigned delivery receipt handle.
    pub fn new(job_id: impl Into<String>, video_id: impl Into<String>) -> Self {
        Self {
            job_id: job_id.into(),
            video_id: video_id.into(),
            receipt_handle: None,
        }
    }
}

/// Strategy port for external queue push/pop/ack notifications (`Redis Streams`, `HTTP Queue Bridge`).
#[async_trait]
pub trait QueueBrokerTransport: Send + Sync {
    fn broker_name(&self) -> &'static str;
    async fn publish_job(&self, msg: &BrokerJobMessage) -> CoreResult<()>;
    async fn receive_job(&self, max_wait: Duration) -> CoreResult<Option<BrokerJobMessage>>;
    async fn ack_job(&self, _receipt: &str) -> CoreResult<()> {
        Ok(())
    }
}

#[cfg(feature = "redis-queue")]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RespValue {
    SimpleString(String),
    Error(String),
    Integer(i64),
    BulkString(Option<Vec<u8>>),
    Array(Option<Vec<RespValue>>),
}

#[cfg(feature = "redis-queue")]
#[derive(Clone, PartialEq, Eq)]
struct RedisEndpoint {
    host: String,
    port: u16,
    tls: bool,
    username: Option<String>,
    password: Option<String>,
    db: Option<u32>,
}

#[cfg(feature = "redis-queue")]
impl fmt::Debug for RedisEndpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RedisEndpoint")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("tls", &self.tls)
            .field("username", &self.username)
            .field("password", &self.password.as_ref().map(|_| "[redacted]"))
            .field("db", &self.db)
            .finish()
    }
}

#[cfg(feature = "redis-queue")]
fn percent_decode(raw: &str) -> CoreResult<String> {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 >= bytes.len() {
                return Err(CoreError::Validation(
                    "invalid percent-encoding in Redis URL credentials".to_string(),
                ));
            }
            let hex = std::str::from_utf8(&bytes[i + 1..i + 3]).map_err(|_| {
                CoreError::Validation("invalid UTF-8 in Redis URL percent-encoding".to_string())
            })?;
            let byte = u8::from_str_radix(hex, 16).map_err(|_| {
                CoreError::Validation("invalid hex digit in Redis URL percent-encoding".to_string())
            })?;
            out.push(byte);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out)
        .map_err(|_| CoreError::Validation("Redis URL credentials are not valid UTF-8".to_string()))
}

#[cfg(feature = "redis-queue")]
fn parse_redis_url(raw: &str, force_tls: bool) -> CoreResult<RedisEndpoint> {
    let trimmed = raw.trim();
    let (scheme_tls, rest) = if let Some(r) = trimmed.strip_prefix("rediss://") {
        (true, r)
    } else if let Some(r) = trimmed.strip_prefix("redis://") {
        (false, r)
    } else {
        return Err(CoreError::Validation(
            "Redis URL must start with 'redis://' or 'rediss://'".to_string(),
        ));
    };

    let authority_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let (authority, suffix) = rest.split_at(authority_end);
    let (username, password, host_port) = match authority.rsplit_once('@') {
        Some((userinfo, hp)) => {
            let (u_raw, p_raw) = match userinfo.split_once(':') {
                Some((u, p)) => (u, Some(p)),
                None => ("", Some(userinfo)),
            };
            let username = if u_raw.is_empty() {
                None
            } else {
                Some(percent_decode(u_raw)?)
            };
            let password = match p_raw {
                Some(p) => Some(percent_decode(p)?),
                None => None,
            };
            (username, password, hp)
        }
        None => (None, None, authority),
    };

    let (host, port) = if let Some(after_open) = host_port.strip_prefix('[') {
        let Some((ipv6, rem)) = after_open.split_once(']') else {
            return Err(CoreError::Validation(
                "invalid IPv6 host in Redis URL".to_string(),
            ));
        };
        if ipv6.is_empty() {
            return Err(CoreError::Validation(
                "empty IPv6 host in Redis URL".to_string(),
            ));
        }
        let port = if rem.is_empty() {
            6379
        } else {
            let p_str = rem.strip_prefix(':').ok_or_else(|| {
                CoreError::Validation("invalid port separator in Redis URL".to_string())
            })?;
            p_str
                .parse::<u16>()
                .ok()
                .filter(|&p| p > 0)
                .ok_or_else(|| CoreError::Validation("invalid port in Redis URL".to_string()))?
        };
        (ipv6.to_string(), port)
    } else {
        match host_port.split_once(':') {
            Some((h, p_str)) => {
                if h.is_empty() {
                    return Err(CoreError::Validation("empty host in Redis URL".to_string()));
                }
                let p = p_str
                    .parse::<u16>()
                    .ok()
                    .filter(|&p| p > 0)
                    .ok_or_else(|| {
                        CoreError::Validation("invalid port in Redis URL".to_string())
                    })?;
                (h.to_string(), p)
            }
            None => {
                if host_port.is_empty() {
                    return Err(CoreError::Validation("empty host in Redis URL".to_string()));
                }
                (host_port.to_string(), 6379)
            }
        }
    };

    let db = if let Some(path) = suffix.strip_prefix('/') {
        let db_part = path.split(['?', '#']).next().unwrap_or("");
        if db_part.is_empty() {
            None
        } else {
            let parsed = db_part.parse::<u32>().map_err(|_| {
                CoreError::Validation(format!("invalid Redis database index '/{db_part}'"))
            })?;
            Some(parsed)
        }
    } else {
        None
    };

    Ok(RedisEndpoint {
        host,
        port,
        tls: scheme_tls || force_tls,
        username,
        password,
        db,
    })
}

#[cfg(feature = "redis-queue")]
enum RedisStream {
    Plain(TcpStream),
    Tls(Box<tokio_rustls::client::TlsStream<TcpStream>>),
}

#[cfg(feature = "redis-queue")]
impl AsyncRead for RedisStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_read(cx, buf),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_read(cx, buf),
        }
    }
}

#[cfg(feature = "redis-queue")]
impl AsyncWrite for RedisStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_write(cx, buf),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_flush(cx),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_shutdown(cx),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_shutdown(cx),
        }
    }
}

#[cfg(feature = "redis-queue")]
struct RedisConnection {
    reader: BufReader<RedisStream>,
}

#[cfg(feature = "redis-queue")]
impl RedisConnection {
    fn new(stream: RedisStream) -> Self {
        Self {
            reader: BufReader::new(stream),
        }
    }

    async fn send_command(&mut self, args: &[&[u8]]) -> CoreResult<RespValue> {
        let encoded = encode_resp_command(args);
        self.reader
            .get_mut()
            .write_all(&encoded)
            .await
            .map_err(|err| CoreError::External(format!("failed writing Redis command: {err}")))?;
        self.reader
            .get_mut()
            .flush()
            .await
            .map_err(|err| CoreError::External(format!("failed flushing Redis command: {err}")))?;
        read_resp_value(&mut self.reader, 0).await
    }

    async fn send_pipelined_2(
        &mut self,
        args1: &[&[u8]],
        args2: &[&[u8]],
    ) -> CoreResult<(RespValue, RespValue)> {
        let mut encoded = encode_resp_command(args1);
        encoded.extend_from_slice(&encode_resp_command(args2));
        self.reader
            .get_mut()
            .write_all(&encoded)
            .await
            .map_err(|err| CoreError::External(format!("failed writing Redis pipeline: {err}")))?;
        self.reader
            .get_mut()
            .flush()
            .await
            .map_err(|err| CoreError::External(format!("failed flushing Redis pipeline: {err}")))?;
        let r1 = read_resp_value(&mut self.reader, 0).await?;
        let r2 = read_resp_value(&mut self.reader, 0).await?;
        Ok((r1, r2))
    }
}

#[cfg(feature = "redis-queue")]
fn encode_resp_command(args: &[&[u8]]) -> Vec<u8> {
    let mut out = Vec::with_capacity(args.len() * 16 + 16);
    out.extend_from_slice(format!("*{}\r\n", args.len()).as_bytes());
    for arg in args {
        out.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
        out.extend_from_slice(arg);
        out.extend_from_slice(b"\r\n");
    }
    out
}

#[cfg(feature = "redis-queue")]
async fn read_crlf_line<R: AsyncBufRead + Unpin>(reader: &mut R) -> CoreResult<Vec<u8>> {
    let mut line = Vec::new();
    let n = reader
        .take((MAX_RESP_LINE_BYTES + 1) as u64)
        .read_until(b'\n', &mut line)
        .await
        .map_err(|err| CoreError::External(format!("failed reading RESP2 line: {err}")))?;
    if n == 0 {
        return Err(CoreError::External(
            "Redis broker closed connection unexpectedly (EOF)".to_string(),
        ));
    }
    if line.len() > MAX_RESP_LINE_BYTES {
        return Err(CoreError::External(
            "RESP2 header line exceeded maximum allowed length".to_string(),
        ));
    }
    if !line.ends_with(b"\r\n") {
        return Err(CoreError::External(
            "RESP2 header line missing CRLF terminator".to_string(),
        ));
    }
    line.truncate(line.len() - 2);
    if line.is_empty() {
        return Err(CoreError::External("empty RESP2 header line".to_string()));
    }
    Ok(line)
}

#[cfg(feature = "redis-queue")]
fn read_resp_value<'a, R: AsyncBufRead + Unpin + Send>(
    reader: &'a mut R,
    depth: usize,
) -> Pin<Box<dyn std::future::Future<Output = CoreResult<RespValue>> + Send + 'a>> {
    Box::pin(async move {
        if depth > MAX_RESP_DEPTH {
            return Err(CoreError::External(
                "RESP2 response nesting depth exceeded limit".to_string(),
            ));
        }
        let line = read_crlf_line(reader).await?;
        let prefix = line[0];
        let payload_str = || {
            String::from_utf8(line[1..].to_vec()).map_err(|_| {
                CoreError::External("RESP2 header contains non-UTF-8 bytes".to_string())
            })
        };
        match prefix {
            b'+' => Ok(RespValue::SimpleString(
                String::from_utf8_lossy(&line[1..]).into_owned(),
            )),
            b'-' => Ok(RespValue::Error(
                String::from_utf8_lossy(&line[1..]).into_owned(),
            )),
            b':' => {
                let s = payload_str()?;
                let n = s.parse::<i64>().map_err(|err| {
                    CoreError::External(format!("invalid RESP2 integer '{s}': {err}"))
                })?;
                Ok(RespValue::Integer(n))
            }
            b'$' => {
                let s = payload_str()?;
                let len = s.parse::<isize>().map_err(|err| {
                    CoreError::External(format!("invalid RESP2 bulk length '{s}': {err}"))
                })?;
                if len == -1 {
                    return Ok(RespValue::BulkString(None));
                }
                if len < -1 {
                    return Err(CoreError::External(format!(
                        "invalid negative RESP2 bulk length {len}"
                    )));
                }
                let len_usize = len as usize;
                if len_usize > MAX_RESP_BULK_BYTES {
                    return Err(CoreError::External(format!(
                        "RESP2 bulk length {len_usize} exceeds limit"
                    )));
                }
                let mut data = vec![0u8; len_usize];
                reader.read_exact(&mut data).await.map_err(|err| {
                    CoreError::External(format!("failed reading RESP2 bulk payload: {err}"))
                })?;
                let mut crlf = [0u8; 2];
                reader.read_exact(&mut crlf).await.map_err(|err| {
                    CoreError::External(format!("failed reading RESP2 bulk trailing CRLF: {err}"))
                })?;
                if crlf != *b"\r\n" {
                    return Err(CoreError::External(
                        "RESP2 bulk string missing trailing CRLF".to_string(),
                    ));
                }
                Ok(RespValue::BulkString(Some(data)))
            }
            b'*' => {
                let s = payload_str()?;
                let count = s.parse::<isize>().map_err(|err| {
                    CoreError::External(format!("invalid RESP2 array length '{s}': {err}"))
                })?;
                if count == -1 {
                    return Ok(RespValue::Array(None));
                }
                if count < -1 {
                    return Err(CoreError::External(format!(
                        "invalid negative RESP2 array length {count}"
                    )));
                }
                let count_usize = count as usize;
                if count_usize > MAX_RESP_ARRAY_LEN {
                    return Err(CoreError::External(format!(
                        "RESP2 array length {count_usize} exceeds limit"
                    )));
                }
                let mut items = Vec::with_capacity(count_usize);
                for _ in 0..count_usize {
                    items.push(read_resp_value(reader, depth + 1).await?);
                }
                Ok(RespValue::Array(Some(items)))
            }
            other => Err(CoreError::External(format!(
                "unexpected RESP2 type prefix byte 0x{other:02x}"
            ))),
        }
    })
}

#[cfg(feature = "redis-queue")]
fn cached_root_cert_store() -> &'static rustls::RootCertStore {
    static ROOTS: OnceLock<rustls::RootCertStore> = OnceLock::new();
    ROOTS.get_or_init(|| {
        let mut root_store = rustls::RootCertStore::empty();
        root_store.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        root_store
    })
}

#[cfg(feature = "redis-queue")]
fn default_tls_client_config() -> CoreResult<Arc<rustls::ClientConfig>> {
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let cfg = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|err| CoreError::External(format!("failed configuring Redis TLS: {err}")))?
        .with_root_certificates(cached_root_cert_store().clone())
        .with_no_client_auth();
    Ok(Arc::new(cfg))
}

#[cfg(feature = "redis-queue")]
fn resp_bytes_to_string(val: RespValue, context: &str) -> CoreResult<String> {
    match val {
        RespValue::BulkString(Some(bytes)) => String::from_utf8(bytes)
            .map_err(|_| CoreError::External(format!("{context} contains invalid UTF-8"))),
        RespValue::SimpleString(s) => Ok(s),
        RespValue::Error(msg) => Err(CoreError::External(format!(
            "Redis broker returned error: {msg}"
        ))),
        other => Err(CoreError::External(format!(
            "unexpected RESP2 response for {context}: {other:?}"
        ))),
    }
}

#[cfg(feature = "redis-queue")]
fn parse_stream_entry(entry: RespValue) -> CoreResult<Option<BrokerJobMessage>> {
    let mut entry_parts = match entry {
        RespValue::Array(None) | RespValue::BulkString(None) => return Ok(None),
        RespValue::Array(Some(parts)) if parts.len() >= 2 => parts.into_iter(),
        other => {
            return Err(CoreError::External(format!(
                "malformed Redis stream entry: {other:?}"
            )));
        }
    };
    let msg_id = resp_bytes_to_string(
        entry_parts.next().expect("checked len >= 2"),
        "stream entry id",
    )?;
    let fields = match entry_parts.next() {
        Some(RespValue::Array(Some(kv))) => kv,
        Some(RespValue::Array(None) | RespValue::BulkString(None)) => return Ok(None),
        other => {
            return Err(CoreError::External(format!(
                "malformed Redis stream field list: {other:?}"
            )));
        }
    };
    let mut job_id: Option<String> = None;
    let mut video_id: Option<String> = None;
    let mut iter = fields.into_iter();
    while let (Some(k_val), Some(v_val)) = (iter.next(), iter.next()) {
        let key = resp_bytes_to_string(k_val, "stream field key")?;
        match key.as_str() {
            "job_id" => {
                job_id = Some(resp_bytes_to_string(v_val, "stream job_id")?);
            }
            "video_id" => {
                video_id = Some(resp_bytes_to_string(v_val, "stream video_id")?);
            }
            _ => {}
        }
    }
    let job_id = job_id.filter(|s| !s.trim().is_empty()).ok_or_else(|| {
        CoreError::External(format!(
            "Redis stream entry '{msg_id}' is missing non-empty 'job_id' field"
        ))
    })?;
    Ok(Some(BrokerJobMessage {
        job_id,
        video_id: video_id.unwrap_or_default(),
        receipt_handle: Some(msg_id),
    }))
}

#[cfg(feature = "redis-queue")]
fn parse_xreadgroup_response(resp: RespValue) -> CoreResult<Option<BrokerJobMessage>> {
    let streams = match resp {
        RespValue::Array(None) | RespValue::BulkString(None) => return Ok(None),
        RespValue::Array(Some(items)) => items,
        RespValue::Error(msg) => {
            return Err(CoreError::External(format!(
                "Redis XREADGROUP failed: {msg}"
            )));
        }
        other => {
            return Err(CoreError::External(format!(
                "unexpected Redis XREADGROUP reply: {other:?}"
            )));
        }
    };
    let Some(first_stream) = streams.into_iter().next() else {
        return Ok(None);
    };
    let stream_pair = match first_stream {
        RespValue::Array(Some(pair)) if pair.len() >= 2 => pair,
        other => {
            return Err(CoreError::External(format!(
                "malformed XREADGROUP stream tuple: {other:?}"
            )));
        }
    };
    let entries = match stream_pair.into_iter().nth(1) {
        Some(RespValue::Array(Some(entries))) => entries,
        Some(RespValue::Array(None)) => return Ok(None),
        other => {
            return Err(CoreError::External(format!(
                "malformed XREADGROUP entries list: {other:?}"
            )));
        }
    };
    let Some(first_entry) = entries.into_iter().next() else {
        return Ok(None);
    };
    parse_stream_entry(first_entry)
}

#[cfg(feature = "redis-queue")]
struct ParsedAutoclaimResponse {
    next_cursor: Option<String>,
    messages: Vec<BrokerJobMessage>,
    poison_ids: Vec<String>,
}

#[cfg(feature = "redis-queue")]
fn parse_xautoclaim_response(resp: RespValue) -> CoreResult<ParsedAutoclaimResponse> {
    let items = match resp {
        RespValue::Array(Some(items)) if items.len() >= 2 => items,
        RespValue::Array(None) | RespValue::BulkString(None) => {
            return Ok(ParsedAutoclaimResponse {
                next_cursor: None,
                messages: Vec::new(),
                poison_ids: Vec::new(),
            });
        }
        RespValue::Error(msg) => {
            return Err(CoreError::External(format!(
                "Redis XAUTOCLAIM failed: {msg}"
            )));
        }
        other => {
            return Err(CoreError::External(format!(
                "unexpected Redis XAUTOCLAIM reply: {other:?}"
            )));
        }
    };
    let mut iter = items.into_iter();
    let next_cursor = resp_bytes_to_string(
        iter.next().expect("checked len >= 2"),
        "XAUTOCLAIM next cursor",
    )?;
    let entries = match iter.next() {
        Some(RespValue::Array(Some(entries))) => entries,
        Some(RespValue::Array(None) | RespValue::BulkString(None)) => Vec::new(),
        other => {
            return Err(CoreError::External(format!(
                "malformed XAUTOCLAIM entries list: {other:?}"
            )));
        }
    };
    let mut messages = Vec::new();
    let mut poison_ids = Vec::new();
    for entry in entries {
        let peek_id = match &entry {
            RespValue::Array(Some(parts)) if !parts.is_empty() => match &parts[0] {
                RespValue::BulkString(Some(bytes)) => std::str::from_utf8(bytes)
                    .ok()
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty()),
                RespValue::SimpleString(text) => {
                    Some(text.trim().to_string()).filter(|s| !s.is_empty())
                }
                _ => None,
            },
            _ => None,
        };
        match parse_stream_entry(entry) {
            Ok(Some(msg)) => messages.push(msg),
            Ok(None) => {
                if let Some(id) = peek_id {
                    poison_ids.push(id);
                }
            }
            Err(err) => {
                tracing::warn!(
                    error = %err,
                    msg_id = ?peek_id,
                    "skipping and acknowledging malformed Redis PEL entry from XAUTOCLAIM"
                );
                if let Some(id) = peek_id {
                    poison_ids.push(id);
                }
            }
        }
    }
    Ok(ParsedAutoclaimResponse {
        next_cursor: Some(next_cursor),
        messages,
        poison_ids,
    })
}

/// Hardened Redis Streams RESP2 transport (`XGROUP CREATE`, `XADD`, `XREADGROUP`, `XACK`)
/// supporting both plain TCP (`redis://`) and TLS (`rediss://` / `redis_tls = true`) with `AUTH`.
#[cfg(feature = "redis-queue")]
const DEFAULT_REDIS_STREAM_MAXLEN: usize = 100_000;
#[cfg(feature = "redis-queue")]
const DEFAULT_REDIS_AUTOCLAIM_MIN_IDLE: Duration = Duration::from_secs(300);
#[cfg(feature = "redis-queue")]
const DEFAULT_REDIS_AUTOCLAIM_INTERVAL: Duration = Duration::from_secs(60);
#[cfg(feature = "redis-queue")]
const DEFAULT_REDIS_READER_BLOCK_MS: u64 = 2_000;
#[cfg(feature = "http-bridge")]
const MAX_HTTP_BRIDGE_BODY_BYTES: usize = 2 * 1024 * 1024;

#[cfg(feature = "redis-queue")]
struct ReaderDropGuard {
    cancel: CancellationToken,
}

#[cfg(feature = "redis-queue")]
impl Drop for ReaderDropGuard {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

#[cfg(feature = "redis-queue")]
struct RedisReaderHandle {
    rx: Arc<tokio::sync::Mutex<mpsc::Receiver<CoreResult<BrokerJobMessage>>>>,
    _guard: Arc<ReaderDropGuard>,
}

#[cfg(feature = "redis-queue")]
#[derive(Clone)]
pub struct RedisStreamsBroker {
    endpoint: RedisEndpoint,
    stream_key: String,
    consumer_group: String,
    consumer_name: String,
    max_stream_len: usize,
    io_timeout: Duration,
    autoclaim_min_idle: Duration,
    autoclaim_interval: Duration,
    tls_config: Option<Arc<rustls::ClientConfig>>,
    cmd_conn: Arc<tokio::sync::Mutex<Option<RedisConnection>>>,
    group_ensured: Arc<tokio::sync::Mutex<bool>>,
    last_autoclaim: Arc<tokio::sync::Mutex<Option<Instant>>>,
    autoclaim_cursor: Arc<tokio::sync::Mutex<String>>,
    autoclaim_buffer: Arc<tokio::sync::Mutex<VecDeque<BrokerJobMessage>>>,
    reader: Arc<tokio::sync::Mutex<Option<RedisReaderHandle>>>,
}

#[cfg(feature = "redis-queue")]
impl fmt::Debug for RedisStreamsBroker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RedisStreamsBroker")
            .field("endpoint", &self.endpoint)
            .field("stream_key", &self.stream_key)
            .field("consumer_group", &self.consumer_group)
            .field("consumer_name", &self.consumer_name)
            .field("io_timeout", &self.io_timeout)
            .finish()
    }
}

#[cfg(feature = "redis-queue")]
impl RedisStreamsBroker {
    /// Creates a new [`RedisStreamsBroker`] targeting `redis://` or `rediss://`.
    pub fn new(
        redis_url: impl AsRef<str>,
        stream_key: impl Into<String>,
        consumer_group: impl Into<String>,
        consumer_name: impl Into<String>,
        force_tls: bool,
    ) -> CoreResult<Self> {
        let endpoint = parse_redis_url(redis_url.as_ref(), force_tls)?;
        let stream_key = stream_key.into().trim().to_string();
        let consumer_group = consumer_group.into().trim().to_string();
        let consumer_name = consumer_name.into().trim().to_string();
        if stream_key.is_empty() {
            return Err(CoreError::Validation(
                "redis_stream_key must not be empty".to_string(),
            ));
        }
        if consumer_group.is_empty() {
            return Err(CoreError::Validation(
                "redis_consumer_group must not be empty".to_string(),
            ));
        }
        if consumer_name.is_empty() {
            return Err(CoreError::Validation(
                "redis_consumer_name must not be empty".to_string(),
            ));
        }
        Ok(Self {
            endpoint,
            stream_key,
            consumer_group,
            consumer_name,
            max_stream_len: DEFAULT_REDIS_STREAM_MAXLEN,
            io_timeout: Duration::from_secs(5),
            autoclaim_min_idle: DEFAULT_REDIS_AUTOCLAIM_MIN_IDLE,
            autoclaim_interval: DEFAULT_REDIS_AUTOCLAIM_INTERVAL,
            tls_config: None,
            cmd_conn: Arc::new(tokio::sync::Mutex::new(None)),
            group_ensured: Arc::new(tokio::sync::Mutex::new(false)),
            last_autoclaim: Arc::new(tokio::sync::Mutex::new(None)),
            autoclaim_cursor: Arc::new(tokio::sync::Mutex::new("0-0".to_string())),
            autoclaim_buffer: Arc::new(tokio::sync::Mutex::new(VecDeque::new())),
            reader: Arc::new(tokio::sync::Mutex::new(None)),
        })
    }

    /// Overrides the approximate `MAXLEN ~ <cap>` trim limit passed on every `XADD`.
    pub fn with_max_stream_len(mut self, max_stream_len: usize) -> Self {
        self.max_stream_len = max_stream_len.max(1);
        self
    }

    /// Configures periodic `XAUTOCLAIM` idle threshold and sweep interval for crashed-worker PEL recovery.
    pub fn with_autoclaim(mut self, min_idle: Duration, interval: Duration) -> Self {
        self.autoclaim_min_idle = min_idle.max(Duration::from_millis(1));
        self.autoclaim_interval = interval;
        self
    }

    /// Builds a [`RedisStreamsBroker`] from [`QueueConfig`].
    pub fn from_config(cfg: &QueueConfig) -> CoreResult<Self> {
        let redis_url = cfg
            .redis_url
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                CoreError::Validation(
                    "queue.redis_url is required for RedisStreamsBroker".to_string(),
                )
            })?;
        let consumer_name = cfg
            .redis_consumer_name
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned)
            .unwrap_or_else(|| format!("worker-{}", stream_core::new_id()));
        Self::new(
            redis_url,
            &cfg.redis_stream_key,
            &cfg.redis_consumer_group,
            consumer_name,
            cfg.redis_tls,
        )
    }

    /// Overrides the `rustls::ClientConfig` used when `tls` is enabled (useful for custom CAs or tests).
    pub fn with_tls_config(mut self, tls_config: Arc<rustls::ClientConfig>) -> Self {
        self.tls_config = Some(tls_config);
        self
    }

    async fn connect_and_auth(&self) -> CoreResult<RedisConnection> {
        let host = self.endpoint.host.as_str();
        let port = self.endpoint.port;
        let tcp = tokio::time::timeout(self.io_timeout, TcpStream::connect((host, port)))
            .await
            .map_err(|_| {
                CoreError::External(format!("Redis connect to '{host}:{port}' timed out"))
            })?
            .map_err(|err| {
                CoreError::External(format!("failed to connect Redis '{host}:{port}': {err}"))
            })?;

        let stream = if self.endpoint.tls {
            let tls_cfg = match &self.tls_config {
                Some(c) => Arc::clone(c),
                None => default_tls_client_config()?,
            };
            let connector = tokio_rustls::TlsConnector::from(tls_cfg);
            let server_name =
                rustls_pki_types::ServerName::try_from(host.to_string()).map_err(|err| {
                    CoreError::Validation(format!("invalid TLS server name '{host}': {err}"))
                })?;
            let tls_stream =
                tokio::time::timeout(self.io_timeout, connector.connect(server_name, tcp))
                    .await
                    .map_err(|_| {
                        CoreError::External(format!(
                            "Redis TLS handshake with '{host}:{port}' timed out"
                        ))
                    })?
                    .map_err(|err| {
                        CoreError::External(format!(
                            "Redis TLS handshake with '{host}:{port}' failed: {err}"
                        ))
                    })?;
            RedisStream::Tls(Box::new(tls_stream))
        } else {
            RedisStream::Plain(tcp)
        };

        let mut conn = RedisConnection::new(stream);
        if let Some(password) = &self.endpoint.password {
            let resp = match &self.endpoint.username {
                Some(user) => {
                    tokio::time::timeout(
                        self.io_timeout,
                        conn.send_command(&[b"AUTH", user.as_bytes(), password.as_bytes()]),
                    )
                    .await
                }
                None => {
                    tokio::time::timeout(
                        self.io_timeout,
                        conn.send_command(&[b"AUTH", password.as_bytes()]),
                    )
                    .await
                }
            }
            .map_err(|_| CoreError::External("Redis AUTH timed out".to_string()))??;
            match resp {
                RespValue::SimpleString(_) => {}
                RespValue::Error(msg) => {
                    return Err(CoreError::External(format!("Redis AUTH failed: {msg}")));
                }
                other => {
                    return Err(CoreError::External(format!(
                        "unexpected Redis AUTH reply: {other:?}"
                    )));
                }
            }
        }

        if let Some(db) = self.endpoint.db.filter(|&d| d > 0) {
            let db_str = db.to_string();
            let resp = tokio::time::timeout(
                self.io_timeout,
                conn.send_command(&[b"SELECT", db_str.as_bytes()]),
            )
            .await
            .map_err(|_| CoreError::External("Redis SELECT timed out".to_string()))??;
            match resp {
                RespValue::SimpleString(_) => {}
                RespValue::Error(msg) => {
                    return Err(CoreError::External(format!("Redis SELECT failed: {msg}")));
                }
                other => {
                    return Err(CoreError::External(format!(
                        "unexpected Redis SELECT reply: {other:?}"
                    )));
                }
            }
        }

        Ok(conn)
    }

    async fn exec_on(
        &self,
        slot: &tokio::sync::Mutex<Option<RedisConnection>>,
        args: &[&[u8]],
        timeout: Duration,
        retry_on_io_error: bool,
    ) -> CoreResult<RespValue> {
        let mut guard = slot.lock().await;
        let max_attempts = if retry_on_io_error { 2 } else { 1 };
        for attempt in 0..max_attempts {
            let mut conn = match guard.take() {
                Some(c) => c,
                None => self.connect_and_auth().await?,
            };
            match tokio::time::timeout(timeout, conn.send_command(args)).await {
                Ok(Ok(val)) => {
                    *guard = Some(conn);
                    return Ok(val);
                }
                Ok(Err(err)) => {
                    drop(conn);
                    if attempt + 1 >= max_attempts {
                        return Err(err);
                    }
                }
                Err(_) => {
                    drop(conn);
                    return Err(CoreError::External(format!(
                        "Redis command timed out after {}ms",
                        timeout.as_millis()
                    )));
                }
            }
        }
        unreachable!("loop returns before exit")
    }

    async fn exec_pipelined_2_on(
        &self,
        slot: &tokio::sync::Mutex<Option<RedisConnection>>,
        args1: &[&[u8]],
        args2: &[&[u8]],
        timeout: Duration,
    ) -> CoreResult<(RespValue, RespValue)> {
        let mut guard = slot.lock().await;
        for attempt in 0..2 {
            let mut conn = match guard.take() {
                Some(c) => c,
                None => self.connect_and_auth().await?,
            };
            match tokio::time::timeout(timeout, conn.send_pipelined_2(args1, args2)).await {
                Ok(Ok(vals)) => {
                    *guard = Some(conn);
                    return Ok(vals);
                }
                Ok(Err(err)) => {
                    drop(conn);
                    if attempt == 1 {
                        return Err(err);
                    }
                }
                Err(_) => {
                    drop(conn);
                    return Err(CoreError::External(format!(
                        "Redis pipelined command timed out after {}ms",
                        timeout.as_millis()
                    )));
                }
            }
        }
        unreachable!("loop returns on attempt 1")
    }

    async fn ensure_group(&self) -> CoreResult<()> {
        let mut ensured = self.group_ensured.lock().await;
        if *ensured {
            return Ok(());
        }
        let resp = self
            .exec_on(
                &self.cmd_conn,
                &[
                    b"XGROUP",
                    b"CREATE",
                    self.stream_key.as_bytes(),
                    self.consumer_group.as_bytes(),
                    b"0",
                    b"MKSTREAM",
                ],
                self.io_timeout,
                true,
            )
            .await?;
        match resp {
            RespValue::SimpleString(_) => {
                *ensured = true;
                Ok(())
            }
            RespValue::Error(msg) if msg.starts_with("BUSYGROUP") => {
                *ensured = true;
                Ok(())
            }
            RespValue::Error(msg) => Err(CoreError::External(format!(
                "Redis XGROUP CREATE failed: {msg}"
            ))),
            other => Err(CoreError::External(format!(
                "unexpected Redis XGROUP CREATE reply: {other:?}"
            ))),
        }
    }

    async fn try_autoclaim_once(&self) -> CoreResult<Option<BrokerJobMessage>> {
        {
            let mut last = self.last_autoclaim.lock().await;
            if let Some(prev) = *last {
                if prev.elapsed() < self.autoclaim_interval {
                    return Ok(None);
                }
            }
            *last = Some(Instant::now());
        }

        let cursor = self.autoclaim_cursor.lock().await.clone();
        let min_idle_ms = self.autoclaim_min_idle.as_millis().max(1).to_string();
        let resp = match self
            .exec_on(
                &self.cmd_conn,
                &[
                    b"XAUTOCLAIM",
                    self.stream_key.as_bytes(),
                    self.consumer_group.as_bytes(),
                    self.consumer_name.as_bytes(),
                    min_idle_ms.as_bytes(),
                    cursor.as_bytes(),
                    b"COUNT",
                    b"50",
                ],
                self.io_timeout,
                true,
            )
            .await
        {
            Ok(resp) => resp,
            Err(err) => {
                tracing::debug!(error = %err, "Redis XAUTOCLAIM failed; continuing to XREADGROUP");
                return Ok(None);
            }
        };

        if let RespValue::Error(ref msg) = resp {
            if msg.contains("NOGROUP") {
                *self.group_ensured.lock().await = false;
                self.ensure_group().await?;
                return Ok(None);
            }
            tracing::debug!(error = %msg, "Redis XAUTOCLAIM returned error; continuing to XREADGROUP");
            return Ok(None);
        }

        match parse_xautoclaim_response(resp) {
            Ok(parsed) => {
                if let Some(next) = parsed.next_cursor {
                    *self.autoclaim_cursor.lock().await = next;
                }
                for poison_id in parsed.poison_ids {
                    let _ = self
                        .exec_pipelined_2_on(
                            &self.cmd_conn,
                            &[
                                b"XACK",
                                self.stream_key.as_bytes(),
                                self.consumer_group.as_bytes(),
                                poison_id.as_bytes(),
                            ],
                            &[b"XDEL", self.stream_key.as_bytes(), poison_id.as_bytes()],
                            self.io_timeout,
                        )
                        .await;
                }
                let mut iter = parsed.messages.into_iter();
                let first = iter.next();
                if let Some(first_msg) = first {
                    let mut buf = self.autoclaim_buffer.lock().await;
                    buf.extend(iter);
                    return Ok(Some(first_msg));
                }
                Ok(None)
            }
            Err(err) => {
                tracing::debug!(error = %err, "failed parsing Redis XAUTOCLAIM response");
                Ok(None)
            }
        }
    }

    async fn ensure_reader_started(
        &self,
        block_hint: Duration,
    ) -> Arc<tokio::sync::Mutex<mpsc::Receiver<CoreResult<BrokerJobMessage>>>> {
        let mut guard = self.reader.lock().await;
        if let Some(handle) = guard.as_ref() {
            return Arc::clone(&handle.rx);
        }
        let (tx, rx) = mpsc::channel(16);
        let cancel = CancellationToken::new();
        let rx_arc = Arc::new(tokio::sync::Mutex::new(rx));
        let broker = self.clone();
        let task_cancel = cancel.clone();
        let block_ms = block_hint
            .as_millis()
            .clamp(50, DEFAULT_REDIS_READER_BLOCK_MS as u128) as u64;
        tokio::spawn(async move {
            let mut conn: Option<RedisConnection> = None;
            loop {
                if task_cancel.is_cancelled() {
                    break;
                }
                let mut active_conn = match conn.take() {
                    Some(c) => c,
                    None => {
                        let connect_fut = broker.connect_and_auth();
                        let connected = tokio::select! {
                            biased;
                            _ = task_cancel.cancelled() => break,
                            res = connect_fut => res,
                        };
                        match connected {
                            Ok(c) => c,
                            Err(err) => {
                                let _ = tx.send(Err(err)).await;
                                tokio::select! {
                                    biased;
                                    _ = task_cancel.cancelled() => break,
                                    _ = tokio::time::sleep(Duration::from_millis(200)) => continue,
                                }
                            }
                        }
                    }
                };
                let block_ms_str = block_ms.to_string();
                let read_timeout = Duration::from_millis(block_ms) + broker.io_timeout;
                let xread_args: [&[u8]; 9] = [
                    b"XREADGROUP",
                    b"GROUP",
                    broker.consumer_group.as_bytes(),
                    broker.consumer_name.as_bytes(),
                    b"COUNT",
                    b"1",
                    b"BLOCK",
                    block_ms_str.as_bytes(),
                    b"STREAMS",
                ];
                let xread_full: [&[u8]; 11] = [
                    xread_args[0],
                    xread_args[1],
                    xread_args[2],
                    xread_args[3],
                    xread_args[4],
                    xread_args[5],
                    xread_args[6],
                    xread_args[7],
                    xread_args[8],
                    broker.stream_key.as_bytes(),
                    b">",
                ];
                let read_res = tokio::select! {
                    biased;
                    _ = task_cancel.cancelled() => break,
                    res = tokio::time::timeout(
                        read_timeout,
                        active_conn.send_command(&xread_full),
                    ) => res,
                };
                let resp = match read_res {
                    Ok(Ok(val)) => val,
                    Ok(Err(err)) => {
                        drop(active_conn);
                        tracing::debug!(error = %err, "Redis reader connection error; reconnecting");
                        continue;
                    }
                    Err(_) => {
                        drop(active_conn);
                        tracing::debug!("Redis reader XREADGROUP timed out; reconnecting");
                        continue;
                    }
                };
                if let RespValue::Error(ref msg) = resp {
                    if msg.contains("NOGROUP") {
                        conn = Some(active_conn);
                        *broker.group_ensured.lock().await = false;
                        if let Err(err) = broker.ensure_group().await {
                            let _ = tx.send(Err(err)).await;
                        }
                        continue;
                    }
                }
                match parse_xreadgroup_response(resp) {
                    Ok(Some(msg)) => {
                        conn = Some(active_conn);
                        let send_fut = tx.send(Ok(msg));
                        tokio::select! {
                            biased;
                            _ = task_cancel.cancelled() => break,
                            res = send_fut => {
                                if res.is_err() {
                                    break;
                                }
                            }
                        }
                    }
                    Ok(None) => {
                        conn = Some(active_conn);
                    }
                    Err(err) => {
                        // Drop socket on malformed/unexpected framing (e.g., stale reply after
                        // server interruption) so the next loop opens a clean RESP2 stream.
                        drop(active_conn);
                        tracing::debug!(error = %err, "Redis XREADGROUP framing error; reconnecting socket");
                    }
                }
            }
        });
        *guard = Some(RedisReaderHandle {
            rx: Arc::clone(&rx_arc),
            _guard: Arc::new(ReaderDropGuard { cancel }),
        });
        rx_arc
    }
}

#[cfg(feature = "redis-queue")]
#[async_trait]
impl QueueBrokerTransport for RedisStreamsBroker {
    fn broker_name(&self) -> &'static str {
        "redis_streams"
    }

    async fn publish_job(&self, msg: &BrokerJobMessage) -> CoreResult<()> {
        let maxlen_str = self.max_stream_len.to_string();
        let resp = self
            .exec_on(
                &self.cmd_conn,
                &[
                    b"XADD",
                    self.stream_key.as_bytes(),
                    b"MAXLEN",
                    b"~",
                    maxlen_str.as_bytes(),
                    b"*",
                    b"job_id",
                    msg.job_id.as_bytes(),
                    b"video_id",
                    msg.video_id.as_bytes(),
                ],
                self.io_timeout,
                false,
            )
            .await?;
        let _entry_id = resp_bytes_to_string(resp, "XADD")?;
        Ok(())
    }

    async fn receive_job(&self, max_wait: Duration) -> CoreResult<Option<BrokerJobMessage>> {
        if let Some(buffered) = self.autoclaim_buffer.lock().await.pop_front() {
            return Ok(Some(buffered));
        }
        self.ensure_group().await?;
        if let Some(claimed) = self.try_autoclaim_once().await? {
            return Ok(Some(claimed));
        }
        if max_wait.is_zero() {
            let rx_opt = self.reader.lock().await.as_ref().map(|h| Arc::clone(&h.rx));
            if let Some(rx_arc) = rx_opt {
                let mut rx = rx_arc.lock().await;
                return match rx.try_recv() {
                    Ok(Ok(msg)) => Ok(Some(msg)),
                    Ok(Err(err)) => Err(err),
                    Err(_) => Ok(None),
                };
            }
            let resp = self
                .exec_on(
                    &self.cmd_conn,
                    &[
                        b"XREADGROUP",
                        b"GROUP",
                        self.consumer_group.as_bytes(),
                        self.consumer_name.as_bytes(),
                        b"COUNT",
                        b"1",
                        b"STREAMS",
                        self.stream_key.as_bytes(),
                        b">",
                    ],
                    self.io_timeout,
                    false,
                )
                .await?;
            return parse_xreadgroup_response(resp);
        }

        let rx_arc = self.ensure_reader_started(max_wait).await;
        let mut rx = rx_arc.lock().await;
        match tokio::time::timeout(max_wait, rx.recv()).await {
            Ok(Some(Ok(msg))) => Ok(Some(msg)),
            Ok(Some(Err(err))) => Err(err),
            Ok(None) | Err(_) => Ok(None),
        }
    }

    async fn ack_job(&self, receipt: &str) -> CoreResult<()> {
        let trimmed = receipt.trim();
        if trimmed.is_empty() {
            return Err(CoreError::Validation(
                "Redis stream receipt_handle must not be empty".to_string(),
            ));
        }
        let (xack_resp, _xdel_resp) = self
            .exec_pipelined_2_on(
                &self.cmd_conn,
                &[
                    b"XACK",
                    self.stream_key.as_bytes(),
                    self.consumer_group.as_bytes(),
                    trimmed.as_bytes(),
                ],
                &[b"XDEL", self.stream_key.as_bytes(), trimmed.as_bytes()],
                self.io_timeout,
            )
            .await?;
        match xack_resp {
            RespValue::Integer(_) => Ok(()),
            RespValue::Error(msg) => Err(CoreError::External(format!("Redis XACK failed: {msg}"))),
            other => Err(CoreError::External(format!(
                "unexpected Redis XACK reply: {other:?}"
            ))),
        }
    }
}

#[cfg(feature = "http-bridge")]
#[derive(Debug, Clone, Copy)]
struct BridgeSsrfDnsResolver {
    allow_private_urls: bool,
}

#[cfg(feature = "http-bridge")]
impl Resolve for BridgeSsrfDnsResolver {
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

/// HTTP webhook/long-poll queue bridge transport (`cfg(feature = "http-bridge")`).
#[cfg(feature = "http-bridge")]
#[derive(Clone)]
pub struct HttpQueueBridgeBroker {
    pub publish_url: String,
    pub receive_url: Option<String>,
    pub ack_url: Option<String>,
    auth_token: Option<String>,
    pub client: reqwest::Client,
}

#[cfg(feature = "http-bridge")]
impl fmt::Debug for HttpQueueBridgeBroker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HttpQueueBridgeBroker")
            .field("publish_url", &self.publish_url)
            .field("receive_url", &self.receive_url)
            .field("ack_url", &self.ack_url)
            .field(
                "auth_token",
                &self.auth_token.as_ref().map(|_| "[redacted]"),
            )
            .finish()
    }
}

#[cfg(feature = "http-bridge")]
impl HttpQueueBridgeBroker {
    /// Builds an SSRF-guarded HTTP queue bridge broker.
    pub fn new(
        publish_url: impl Into<String>,
        receive_url: Option<String>,
        ack_url: Option<String>,
        auth_token: Option<String>,
        allow_private_endpoints: bool,
    ) -> CoreResult<Self> {
        let publish_url = publish_url.into().trim().to_string();
        validate_webhook_target_url(
            "queue.bridge_publish_url",
            &publish_url,
            allow_private_endpoints,
        )?;

        let receive_url = receive_url
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        if let Some(ref url) = receive_url {
            validate_webhook_target_url("queue.bridge_receive_url", url, allow_private_endpoints)?;
        }

        let ack_url = ack_url
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        if let Some(ref url) = ack_url {
            validate_webhook_target_url("queue.bridge_ack_url", url, allow_private_endpoints)?;
        }

        let auth_token = auth_token
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());

        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .no_proxy()
            .redirect(redirect::Policy::none())
            .dns_resolver(Arc::new(BridgeSsrfDnsResolver {
                allow_private_urls: allow_private_endpoints,
            }))
            .build()
            .map_err(|err| {
                CoreError::External(format!("failed building HTTP queue bridge client: {err}"))
            })?;

        Ok(Self {
            publish_url,
            receive_url,
            ack_url,
            auth_token,
            client,
        })
    }

    /// Builds an [`HttpQueueBridgeBroker`] from [`QueueConfig`].
    pub fn from_config(cfg: &QueueConfig) -> CoreResult<Self> {
        let publish_url = cfg
            .bridge_publish_url
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                CoreError::Validation(
                    "queue.bridge_publish_url is required for HttpQueueBridgeBroker".to_string(),
                )
            })?;
        Self::new(
            publish_url,
            cfg.bridge_receive_url.clone(),
            cfg.bridge_ack_url.clone(),
            cfg.bridge_auth_token.clone(),
            cfg.allow_private_endpoints,
        )
    }

    fn apply_auth(&self, req: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        match &self.auth_token {
            Some(tok) => req.bearer_auth(tok),
            None => req,
        }
    }
}

#[cfg(feature = "http-bridge")]
#[async_trait]
impl QueueBrokerTransport for HttpQueueBridgeBroker {
    fn broker_name(&self) -> &'static str {
        "http_bridge"
    }

    async fn publish_job(&self, msg: &BrokerJobMessage) -> CoreResult<()> {
        let req = self.apply_auth(self.client.post(&self.publish_url).json(msg));
        req.send()
            .await
            .map_err(|err| CoreError::External(format!("HTTP queue bridge publish error: {err}")))?
            .error_for_status()
            .map_err(|err| {
                CoreError::External(format!("HTTP queue bridge publish status error: {err}"))
            })?;
        Ok(())
    }

    async fn receive_job(&self, max_wait: Duration) -> CoreResult<Option<BrokerJobMessage>> {
        let Some(ref receive_url) = self.receive_url else {
            return Ok(None);
        };
        let wait_ms = max_wait.as_millis().to_string();
        let mut parsed_url = reqwest::Url::parse(receive_url).map_err(|err| {
            CoreError::Validation(format!("invalid queue.bridge_receive_url: {err}"))
        })?;
        parsed_url
            .query_pairs_mut()
            .append_pair("wait_ms", &wait_ms);
        let req = self.apply_auth(
            self.client
                .get(parsed_url)
                .timeout(max_wait + Duration::from_secs(5)),
        );
        let resp = req.send().await.map_err(|err| {
            CoreError::External(format!("HTTP queue bridge receive error: {err}"))
        })?;
        if resp.status() == reqwest::StatusCode::NO_CONTENT {
            return Ok(None);
        }
        let mut resp = resp.error_for_status().map_err(|err| {
            CoreError::External(format!("HTTP queue bridge receive status error: {err}"))
        })?;
        if let Some(cl) = resp.content_length() {
            if cl > MAX_HTTP_BRIDGE_BODY_BYTES as u64 {
                return Err(CoreError::External(format!(
                    "HTTP queue bridge response body ({cl} bytes) exceeds {MAX_HTTP_BRIDGE_BODY_BYTES} byte limit"
                )));
            }
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = resp.chunk().await.map_err(|err| {
            CoreError::External(format!("HTTP queue bridge receive body error: {err}"))
        })? {
            if bytes.len().saturating_add(chunk.len()) > MAX_HTTP_BRIDGE_BODY_BYTES {
                return Err(CoreError::External(format!(
                    "HTTP queue bridge response body exceeds {MAX_HTTP_BRIDGE_BODY_BYTES} byte limit"
                )));
            }
            bytes.extend_from_slice(&chunk);
        }
        if bytes.is_empty() {
            return Ok(None);
        }
        let parsed: Option<BrokerJobMessage> = serde_json::from_slice(&bytes).map_err(|err| {
            CoreError::External(format!("HTTP queue bridge invalid JSON payload: {err}"))
        })?;
        if let Some(ref msg) = parsed {
            if msg.job_id.trim().is_empty() {
                return Err(CoreError::External(
                    "HTTP queue bridge returned empty job_id".to_string(),
                ));
            }
        }
        Ok(parsed)
    }

    async fn ack_job(&self, receipt: &str) -> CoreResult<()> {
        let Some(ref ack_url) = self.ack_url else {
            return Ok(());
        };
        let trimmed = receipt.trim();
        if trimmed.is_empty() {
            return Err(CoreError::Validation(
                "HTTP queue bridge receipt_handle must not be empty".to_string(),
            ));
        }
        let req = self.apply_auth(
            self.client
                .post(ack_url)
                .json(&serde_json::json!({ "receipt_handle": trimmed })),
        );
        req.send()
            .await
            .map_err(|err| CoreError::External(format!("HTTP queue bridge ack error: {err}")))?
            .error_for_status()
            .map_err(|err| {
                CoreError::External(format!("HTTP queue bridge ack status error: {err}"))
            })?;
        Ok(())
    }
}

const PENDING_ACK_TTL: Duration = Duration::from_secs(1800);
const MAX_PENDING_ACKS: usize = 10_000;
const HEALTHY_BROKER_EMPTY_DB_FALLBACK_COOLDOWN: Duration = Duration::from_secs(5);

/// Decorator around durable SQL [`JobQueue`] using push broker dispatch for fast worker wake
/// and SQL CAS `claim_job_by_id` to guarantee at-most-once active lease per job despite duplicates.
#[derive(Clone)]
pub struct BrokerBackedJobQueue {
    durable: Arc<dyn JobQueue>,
    broker: Arc<dyn QueueBrokerTransport>,
    wake: Arc<Notify>,
    prefetched: Arc<StdMutex<VecDeque<BrokerJobMessage>>>,
    pending_acks: Arc<StdMutex<HashMap<String, (String, Instant)>>>,
    last_empty_db_poll: Arc<StdMutex<Option<Instant>>>,
}

impl BrokerBackedJobQueue {
    pub fn new(durable: Arc<dyn JobQueue>, broker: Arc<dyn QueueBrokerTransport>) -> Self {
        Self {
            durable,
            broker,
            wake: Arc::new(Notify::new()),
            prefetched: Arc::new(StdMutex::new(VecDeque::new())),
            pending_acks: Arc::new(StdMutex::new(HashMap::new())),
            last_empty_db_poll: Arc::new(StdMutex::new(None)),
        }
    }

    fn mark_durable_poll_needed(&self) {
        *self
            .last_empty_db_poll
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = None;
    }

    fn insert_pending_ack(&self, job_id: String, receipt: String, inserted_at: Instant) {
        let mut guard = self.pending_acks.lock().unwrap_or_else(|p| p.into_inner());
        guard.retain(|_, (_, ts)| inserted_at.saturating_duration_since(*ts) < PENDING_ACK_TTL);
        if guard.len() >= MAX_PENDING_ACKS {
            if let Some(oldest_key) = guard
                .iter()
                .min_by_key(|(_, (_, ts))| *ts)
                .map(|(k, _)| k.clone())
            {
                guard.remove(&oldest_key);
            }
        }
        guard.insert(job_id, (receipt, inserted_at));
    }

    fn take_pending_ack(&self, job_id: &str) -> Option<String> {
        let now = Instant::now();
        let mut guard = self.pending_acks.lock().unwrap_or_else(|p| p.into_inner());
        guard.retain(|_, (_, ts)| now.saturating_duration_since(*ts) < PENDING_ACK_TTL);
        guard.remove(job_id).map(|(receipt, _)| receipt)
    }

    #[cfg(test)]
    pub(crate) fn insert_pending_ack_for_test(
        &self,
        job_id: &str,
        receipt: &str,
        inserted_at: Instant,
    ) {
        self.pending_acks
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(job_id.to_string(), (receipt.to_string(), inserted_at));
    }

    #[cfg(test)]
    pub(crate) fn prune_expired_pending_acks(&self) {
        let now = Instant::now();
        self.pending_acks
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .retain(|_, (_, ts)| now.saturating_duration_since(*ts) < PENDING_ACK_TTL);
    }

    #[cfg(test)]
    pub(crate) fn pending_ack_len(&self) -> usize {
        self.pending_acks
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .len()
    }

    async fn ack_best_effort(&self, job_id: &str, receipt: &str) {
        if let Err(err) = self.broker.ack_job(receipt).await {
            tracing::warn!(
                broker = self.broker.broker_name(),
                job_id = %job_id,
                receipt = %receipt,
                error = %err,
                "failed external broker ack"
            );
        }
    }
}

#[async_trait]
impl JobQueue for BrokerBackedJobQueue {
    async fn enqueue(&self, video_id: &str, max_attempts: u32) -> CoreResult<String> {
        let job_id = self.durable.enqueue(video_id, max_attempts).await?;
        self.mark_durable_poll_needed();
        let msg = BrokerJobMessage::new(job_id.clone(), video_id.to_string());
        if let Err(err) = self.broker.publish_job(&msg).await {
            tracing::warn!(
                broker = self.broker.broker_name(),
                job_id = %job_id,
                error = %err,
                "failed external broker push; SQL durable polling fallback remains intact"
            );
        } else {
            self.wake.notify_waiters();
        }
        Ok(job_id)
    }

    async fn enqueue_admitted_job(
        &self,
        video_id: &str,
        max_attempts: u32,
    ) -> CoreResult<Option<String>> {
        let Some(job_id) = self
            .durable
            .enqueue_admitted_job(video_id, max_attempts)
            .await?
        else {
            return Ok(None);
        };
        self.mark_durable_poll_needed();
        let msg = BrokerJobMessage::new(job_id.clone(), video_id.to_string());
        if let Err(err) = self.broker.publish_job(&msg).await {
            tracing::warn!(
                broker = self.broker.broker_name(),
                job_id = %job_id,
                error = %err,
                "failed external broker push; SQL durable polling fallback remains intact"
            );
        } else {
            self.wake.notify_waiters();
        }
        Ok(Some(job_id))
    }

    async fn claim_next(
        &self,
        worker_id: &str,
        lease_secs: i64,
    ) -> CoreResult<Option<TranscodeJob>> {
        let mut broker_healthy_empty = false;
        loop {
            let next_msg = {
                let mut q = self.prefetched.lock().unwrap_or_else(|p| p.into_inner());
                q.pop_front()
            };
            let msg = match next_msg {
                Some(m) => m,
                None => match self.broker.receive_job(Duration::from_millis(0)).await {
                    Ok(Some(m)) => m,
                    Ok(None) => {
                        broker_healthy_empty = true;
                        break;
                    }
                    Err(err) => {
                        self.mark_durable_poll_needed();
                        tracing::warn!(
                            broker = self.broker.broker_name(),
                            error = %err,
                            "external broker receive failed; falling back to durable SQL poll"
                        );
                        break;
                    }
                },
            };

            if let Some(job) = self
                .durable
                .claim_job_by_id(&msg.job_id, worker_id, lease_secs)
                .await?
            {
                self.mark_durable_poll_needed();
                if let Some(receipt) = msg.receipt_handle {
                    self.insert_pending_ack(job.id.clone(), receipt, Instant::now());
                }
                return Ok(Some(job));
            }

            if let Some(receipt) = msg.receipt_handle {
                self.ack_best_effort(&msg.job_id, &receipt).await;
            }
        }
        if broker_healthy_empty {
            let skip_db_poll = self
                .last_empty_db_poll
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .is_some_and(|t| t.elapsed() < HEALTHY_BROKER_EMPTY_DB_FALLBACK_COOLDOWN);
            if skip_db_poll {
                return Ok(None);
            }
        }
        let job = self.durable.claim_next(worker_id, lease_secs).await?;
        let mut last_poll = self
            .last_empty_db_poll
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        *last_poll = if job.is_none() && broker_healthy_empty {
            Some(Instant::now())
        } else {
            None
        };
        Ok(job)
    }

    async fn claim_job_by_id(
        &self,
        job_id: &str,
        worker_id: &str,
        lease_secs: i64,
    ) -> CoreResult<Option<TranscodeJob>> {
        self.durable
            .claim_job_by_id(job_id, worker_id, lease_secs)
            .await
    }

    async fn get_job(&self, job_id: &str) -> CoreResult<Option<TranscodeJob>> {
        self.durable.get_job(job_id).await
    }

    async fn heartbeat(&self, job_id: &str, worker_id: &str, lease_secs: i64) -> CoreResult<()> {
        self.durable.heartbeat(job_id, worker_id, lease_secs).await
    }

    async fn heartbeat_checked(
        &self,
        job_id: &str,
        worker_id: &str,
        lease_secs: i64,
    ) -> CoreResult<HeartbeatOutcome> {
        self.durable
            .heartbeat_checked(job_id, worker_id, lease_secs)
            .await
    }

    async fn heartbeat_checked_fenced(
        &self,
        job_id: &str,
        worker_id: &str,
        lease_secs: i64,
        expected_attempt: Option<u32>,
        expected_dispatch_generation: Option<u32>,
    ) -> CoreResult<HeartbeatOutcome> {
        self.durable
            .heartbeat_checked_fenced(
                job_id,
                worker_id,
                lease_secs,
                expected_attempt,
                expected_dispatch_generation,
            )
            .await
    }

    async fn complete(&self, job_id: &str, worker_id: &str) -> CoreResult<()> {
        self.complete_fenced(job_id, worker_id, None, None).await
    }

    async fn complete_fenced(
        &self,
        job_id: &str,
        worker_id: &str,
        expected_attempt: Option<u32>,
        expected_dispatch_generation: Option<u32>,
    ) -> CoreResult<()> {
        self.durable
            .complete_fenced(
                job_id,
                worker_id,
                expected_attempt,
                expected_dispatch_generation,
            )
            .await?;
        if let Some(receipt) = self.take_pending_ack(job_id) {
            self.ack_best_effort(job_id, &receipt).await;
        }
        Ok(())
    }

    async fn fail(
        &self,
        job_id: &str,
        worker_id: &str,
        error: &str,
        retry_after_secs: i64,
    ) -> CoreResult<()> {
        self.fail_with_options(job_id, worker_id, error, retry_after_secs, true)
            .await
    }

    async fn fail_with_options(
        &self,
        job_id: &str,
        worker_id: &str,
        error: &str,
        retry_after_secs: i64,
        retryable: bool,
    ) -> CoreResult<()> {
        self.fail_with_options_fenced(
            job_id,
            worker_id,
            error,
            retry_after_secs,
            retryable,
            None,
            None,
        )
        .await
    }

    async fn fail_with_options_fenced(
        &self,
        job_id: &str,
        worker_id: &str,
        error: &str,
        retry_after_secs: i64,
        retryable: bool,
        expected_attempt: Option<u32>,
        expected_dispatch_generation: Option<u32>,
    ) -> CoreResult<()> {
        self.durable
            .fail_with_options_fenced(
                job_id,
                worker_id,
                error,
                retry_after_secs,
                retryable,
                expected_attempt,
                expected_dispatch_generation,
            )
            .await?;
        if let Some(receipt) = self.take_pending_ack(job_id) {
            self.ack_best_effort(job_id, &receipt).await;
        }
        Ok(())
    }

    async fn release_lease(&self, job_id: &str, worker_id: &str) -> CoreResult<()> {
        self.release_lease_after_fenced(job_id, worker_id, Duration::ZERO, None, None)
            .await
    }

    async fn release_lease_after(
        &self,
        job_id: &str,
        worker_id: &str,
        delay: Duration,
    ) -> CoreResult<()> {
        self.release_lease_after_fenced(job_id, worker_id, delay, None, None)
            .await
    }

    async fn release_lease_after_fenced(
        &self,
        job_id: &str,
        worker_id: &str,
        delay: Duration,
        expected_attempt: Option<u32>,
        expected_dispatch_generation: Option<u32>,
    ) -> CoreResult<()> {
        self.durable
            .release_lease_after_fenced(
                job_id,
                worker_id,
                delay,
                expected_attempt,
                expected_dispatch_generation,
            )
            .await?;
        if let Some(receipt) = self.take_pending_ack(job_id) {
            self.ack_best_effort(job_id, &receipt).await;
        }
        if delay.is_zero() {
            self.mark_durable_poll_needed();
            self.wake.notify_one();
        }
        Ok(())
    }

    async fn wait_until_ready(&self, max_wait: Duration) {
        if !self
            .prefetched
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_empty()
        {
            return;
        }
        let started = Instant::now();
        tokio::select! {
            biased;
            _ = self.wake.notified() => {}
            res = self.broker.receive_job(max_wait) => {
                match res {
                    Ok(Some(msg)) => {
                        self.prefetched
                            .lock()
                            .unwrap_or_else(|p| p.into_inner())
                            .push_back(msg);
                    }
                    Ok(None) => {
                        let elapsed = started.elapsed();
                        if let Some(remaining) = max_wait.checked_sub(elapsed) {
                            if remaining > Duration::from_millis(5) {
                                self.durable.wait_until_ready(remaining).await;
                            }
                        }
                    }
                    Err(err) => {
                        tracing::debug!(
                            broker = self.broker.broker_name(),
                            error = %err,
                            "broker wait failed; falling back to durable SQL wait"
                        );
                        let elapsed = started.elapsed();
                        if let Some(remaining) = max_wait.checked_sub(elapsed) {
                            self.durable.wait_until_ready(remaining).await;
                        }
                    }
                }
            }
        }
    }

    async fn reclaim_or_deadletter_expired_leases(
        &self,
        now: DateTime<Utc>,
        retry_after_secs: i64,
    ) -> CoreResult<ExpiredLeaseSweepReport> {
        let report = self
            .durable
            .reclaim_or_deadletter_expired_leases(now, retry_after_secs)
            .await?;
        for (job_id, video_id) in &report.requeued {
            let msg = BrokerJobMessage::new(job_id.clone(), video_id.clone());
            if let Err(err) = self.broker.publish_job(&msg).await {
                tracing::warn!(
                    broker = self.broker.broker_name(),
                    job_id = %job_id,
                    error = %err,
                    "failed broker re-publish for reclaimed lease; SQL polling fallback intact"
                );
            }
        }
        if !report.requeued.is_empty() {
            self.mark_durable_poll_needed();
            self.wake.notify_waiters();
        }
        Ok(report)
    }

    async fn enqueue_chunk_fanout(
        &self,
        parent_job_id: &str,
        worker_id: &str,
        expected_attempt: u32,
        parent_meta_json: Option<&str>,
        chunks: &[ChunkFanoutItem],
    ) -> CoreResult<Vec<TranscodeJob>> {
        self.enqueue_chunk_fanout_fenced(
            parent_job_id,
            worker_id,
            expected_attempt,
            None,
            parent_meta_json,
            chunks,
        )
        .await
    }

    async fn enqueue_chunk_fanout_fenced(
        &self,
        parent_job_id: &str,
        worker_id: &str,
        expected_attempt: u32,
        expected_dispatch_generation: Option<u32>,
        parent_meta_json: Option<&str>,
        chunks: &[ChunkFanoutItem],
    ) -> CoreResult<Vec<TranscodeJob>> {
        let created = self
            .durable
            .enqueue_chunk_fanout_fenced(
                parent_job_id,
                worker_id,
                expected_attempt,
                expected_dispatch_generation,
                parent_meta_json,
                chunks,
            )
            .await?;
        if let Some(receipt) = self.take_pending_ack(parent_job_id) {
            self.ack_best_effort(parent_job_id, &receipt).await;
        }
        if !created.is_empty() {
            self.mark_durable_poll_needed();
        }
        for child in &created {
            let msg = BrokerJobMessage::new(child.id.clone(), child.video_id.clone());
            if let Err(err) = self.broker.publish_job(&msg).await {
                tracing::warn!(
                    broker = self.broker.broker_name(),
                    job_id = %child.id,
                    error = %err,
                    "failed external broker push for distributed chunk job; SQL polling fallback intact"
                );
            }
        }
        if !created.is_empty() {
            self.wake.notify_waiters();
        }
        Ok(created)
    }

    async fn try_complete_chunk_and_enqueue_stitch(
        &self,
        chunk_job_id: &str,
        worker_id: &str,
        expected_attempt: u32,
        chunk_meta_json: &str,
    ) -> CoreResult<Option<TranscodeJob>> {
        self.try_complete_chunk_and_enqueue_stitch_fenced(
            chunk_job_id,
            worker_id,
            expected_attempt,
            None,
            chunk_meta_json,
        )
        .await
    }

    async fn try_complete_chunk_and_enqueue_stitch_fenced(
        &self,
        chunk_job_id: &str,
        worker_id: &str,
        expected_attempt: u32,
        expected_dispatch_generation: Option<u32>,
        chunk_meta_json: &str,
    ) -> CoreResult<Option<TranscodeJob>> {
        let stitch_opt = self
            .durable
            .try_complete_chunk_and_enqueue_stitch_fenced(
                chunk_job_id,
                worker_id,
                expected_attempt,
                expected_dispatch_generation,
                chunk_meta_json,
            )
            .await?;
        if let Some(receipt) = self.take_pending_ack(chunk_job_id) {
            self.ack_best_effort(chunk_job_id, &receipt).await;
        }
        if let Some(ref stitch_job) = stitch_opt {
            self.mark_durable_poll_needed();
            let msg = BrokerJobMessage::new(stitch_job.id.clone(), stitch_job.video_id.clone());
            if let Err(err) = self.broker.publish_job(&msg).await {
                tracing::warn!(
                    broker = self.broker.broker_name(),
                    job_id = %stitch_job.id,
                    error = %err,
                    "failed external broker push for stitch job; SQL polling fallback intact"
                );
            }
            self.wake.notify_waiters();
        }
        Ok(stitch_opt)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::Mutex;

    use chrono::Utc;
    use stream_core::{
        ManifestMode, MetadataStore, SourceType, UploadSession, VideoAsset, VideoStatus,
    };
    use stream_metadata::SqliteMetadataStore;

    use super::*;
    use crate::SqliteJobQueue;

    struct DuplicateDeliveryMockBroker {
        msgs: Mutex<VecDeque<BrokerJobMessage>>,
    }

    #[async_trait]
    impl QueueBrokerTransport for DuplicateDeliveryMockBroker {
        fn broker_name(&self) -> &'static str {
            "mock_http_bridge"
        }

        async fn publish_job(&self, msg: &BrokerJobMessage) -> CoreResult<()> {
            // Intentionally inject TWO duplicate deliveries for every enqueue!
            let mut g = self.msgs.lock().unwrap();
            g.push_back(msg.clone());
            g.push_back(msg.clone());
            Ok(())
        }

        async fn receive_job(&self, _max_wait: Duration) -> CoreResult<Option<BrokerJobMessage>> {
            Ok(self.msgs.lock().unwrap().pop_front())
        }
    }

    #[tokio::test]
    async fn broker_duplicate_delivery_is_fenced_by_sql_cas() {
        let dir = tempfile::tempdir().unwrap();
        let db_url = format!("sqlite://{}?mode=rwc", dir.path().join("q.db").display());
        let meta = SqliteMetadataStore::connect_and_migrate(&db_url)
            .await
            .unwrap();
        let now = Utc::now();
        meta.create_video(
            &VideoAsset {
                id: "vid_dup".into(),
                tenant_id: None,
                title: Some("Dup".into()),
                original_filename: Some("a.mp4".into()),
                source_type: SourceType::VodUpload,
                manifest_mode: ManifestMode::Vod,
                status: VideoStatus::Queued,
                progress_pct: 0,
                stage_detail: None,
                source_key: Some("videos/vid_dup/raw/source.mp4".into()),
                hls_master_key: None,
                dash_manifest_key: None,
                poster_key: None,
                storyboard_key: None,
                has_dash: false,
                duration_secs: None,
                source_width: None,
                source_height: None,
                webhook_url: None,
                error_message: None,
                storage_location: "local".into(),
                encryption_mode: None,
                created_at: now,
                updated_at: now,
            },
            &UploadSession {
                id: "up_dup".into(),
                video_id: "vid_dup".into(),
                target_key: "videos/vid_dup/raw/source.mp4".into(),
                storage_upload_id: None,
                total_bytes: 10,
                received_bytes: 10,
                completed: true,
                created_at: now,
                updated_at: now,
            },
        )
        .await
        .unwrap();

        let durable = Arc::new(SqliteJobQueue::new(meta.pool().clone()));
        let broker = Arc::new(DuplicateDeliveryMockBroker {
            msgs: Mutex::new(VecDeque::new()),
        });
        let queue = BrokerBackedJobQueue::new(durable, broker);
        let job_id = queue.enqueue("vid_dup", 3).await.unwrap();

        // Worker 1 receives delivery #1 and claims successfully.
        let claimed1 = queue.claim_next("worker-1", 60).await.unwrap();
        assert_eq!(claimed1.unwrap().id, job_id);

        // Worker 2 receives duplicate delivery #2 of same job_id -> SQL CAS blocks double lease!
        let claimed2 = queue.claim_next("worker-2", 60).await.unwrap();
        assert!(claimed2.is_none());
    }

    struct FailingBroker;

    #[async_trait]
    impl QueueBrokerTransport for FailingBroker {
        fn broker_name(&self) -> &'static str {
            "failing_mock"
        }
        async fn publish_job(&self, _msg: &BrokerJobMessage) -> CoreResult<()> {
            Err(CoreError::External("redis down".into()))
        }
        async fn receive_job(&self, _max_wait: Duration) -> CoreResult<Option<BrokerJobMessage>> {
            Err(CoreError::External("redis down".into()))
        }
    }

    #[tokio::test]
    async fn failing_broker_falls_back_to_durable_sql_claim() {
        let dir = tempfile::tempdir().unwrap();
        let db_url = format!("sqlite://{}?mode=rwc", dir.path().join("fb.db").display());
        let meta = SqliteMetadataStore::connect_and_migrate(&db_url)
            .await
            .unwrap();
        let now = Utc::now();
        meta.create_video(
            &VideoAsset {
                id: "vid_fb".into(),
                tenant_id: None,
                title: Some("FB".into()),
                original_filename: Some("a.mp4".into()),
                source_type: SourceType::VodUpload,
                manifest_mode: ManifestMode::Vod,
                status: VideoStatus::Queued,
                progress_pct: 0,
                stage_detail: None,
                source_key: Some("videos/vid_fb/raw/source.mp4".into()),
                hls_master_key: None,
                dash_manifest_key: None,
                poster_key: None,
                storyboard_key: None,
                has_dash: false,
                duration_secs: None,
                source_width: None,
                source_height: None,
                webhook_url: None,
                error_message: None,
                storage_location: "local".into(),
                encryption_mode: None,
                created_at: now,
                updated_at: now,
            },
            &UploadSession {
                id: "up_fb".into(),
                video_id: "vid_fb".into(),
                target_key: "videos/vid_fb/raw/source.mp4".into(),
                storage_upload_id: None,
                total_bytes: 10,
                received_bytes: 10,
                completed: true,
                created_at: now,
                updated_at: now,
            },
        )
        .await
        .unwrap();

        let durable = Arc::new(SqliteJobQueue::new(meta.pool().clone()));
        let queue = BrokerBackedJobQueue::new(durable, Arc::new(FailingBroker));
        let job_id = queue.enqueue("vid_fb", 3).await.unwrap();
        let claimed = queue.claim_next("worker-fb", 60).await.unwrap();
        assert_eq!(claimed.unwrap().id, job_id);
    }

    #[cfg(feature = "redis-queue")]
    #[tokio::test]
    async fn redis_publish_uses_maxlen_and_ack_deletes() {
        use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let seen: Arc<Mutex<Vec<Vec<String>>>> = Arc::new(Mutex::new(Vec::new()));
        let seen_srv = Arc::clone(&seen);

        let srv_task = tokio::spawn(async move {
            let (sock, _) = listener.accept().await.unwrap();
            let (read_half, mut write_half) = sock.into_split();
            let mut reader = BufReader::new(read_half);
            loop {
                let mut hdr = String::new();
                if reader.read_line(&mut hdr).await.unwrap_or(0) == 0 {
                    break;
                }
                let argc: usize = hdr.trim().trim_start_matches('*').parse().unwrap_or(0);
                if argc == 0 {
                    continue;
                }
                let mut parts = Vec::with_capacity(argc);
                for _ in 0..argc {
                    let mut len_line = String::new();
                    reader.read_line(&mut len_line).await.unwrap();
                    let len: usize = len_line.trim().trim_start_matches('$').parse().unwrap();
                    let mut buf = vec![0u8; len + 2];
                    reader.read_exact(&mut buf).await.unwrap();
                    parts.push(String::from_utf8_lossy(&buf[..len]).into_owned());
                }
                let cmd_name = parts.first().map(|s| s.as_str()).unwrap_or("");
                seen_srv.lock().unwrap().push(parts.clone());
                let reply: &[u8] = match cmd_name {
                    "XADD" => b"$3\r\n1-0\r\n",
                    "XACK" | "XDEL" => b":1\r\n",
                    _ => b"+OK\r\n",
                };
                write_half.write_all(reply).await.unwrap();
            }
        });

        let broker = RedisStreamsBroker::new(
            format!("redis://{addr}"),
            "stream:jobs",
            "workers",
            "w1",
            false,
        )
        .unwrap()
        .with_max_stream_len(500);

        broker
            .publish_job(&BrokerJobMessage {
                job_id: "j1".into(),
                video_id: "v1".into(),
                receipt_handle: None,
            })
            .await
            .unwrap();
        broker.ack_job("1-0").await.unwrap();
        drop(broker);
        let _ = tokio::time::timeout(Duration::from_millis(200), srv_task).await;

        let cmds = seen.lock().unwrap();
        assert_eq!(
            cmds[0],
            vec![
                "XADD",
                "stream:jobs",
                "MAXLEN",
                "~",
                "500",
                "*",
                "job_id",
                "j1",
                "video_id",
                "v1"
            ]
        );
        assert_eq!(cmds[1], vec!["XACK", "stream:jobs", "workers", "1-0"]);
        assert_eq!(cmds[2], vec!["XDEL", "stream:jobs", "1-0"]);
    }

    #[cfg(feature = "redis-queue")]
    #[tokio::test]
    async fn redis_receive_job_runs_periodic_xautoclaim_for_crashed_worker_pel_recovery() {
        use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let seen: Arc<Mutex<Vec<Vec<String>>>> = Arc::new(Mutex::new(Vec::new()));
        let seen_srv = Arc::clone(&seen);

        let srv_task = tokio::spawn(async move {
            let (sock, _) = listener.accept().await.unwrap();
            let (read_half, mut write_half) = sock.into_split();
            let mut reader = BufReader::new(read_half);
            loop {
                let mut hdr = String::new();
                if reader.read_line(&mut hdr).await.unwrap_or(0) == 0 {
                    break;
                }
                let argc: usize = hdr.trim().trim_start_matches('*').parse().unwrap_or(0);
                if argc == 0 {
                    continue;
                }
                let mut parts = Vec::with_capacity(argc);
                for _ in 0..argc {
                    let mut len_line = String::new();
                    reader.read_line(&mut len_line).await.unwrap();
                    let len: usize = len_line.trim().trim_start_matches('$').parse().unwrap();
                    let mut buf = vec![0u8; len + 2];
                    reader.read_exact(&mut buf).await.unwrap();
                    parts.push(String::from_utf8_lossy(&buf[..len]).into_owned());
                }
                let cmd_name = parts.first().map(|s| s.as_str()).unwrap_or("");
                seen_srv.lock().unwrap().push(parts.clone());
                let reply: &[u8] = match cmd_name {
                    "XGROUP" => b"+OK\r\n",
                    "XAUTOCLAIM" => {
                        b"*2\r\n$3\r\n0-0\r\n*1\r\n*2\r\n$3\r\n9-0\r\n*4\r\n$6\r\njob_id\r\n$7\r\njob_pel\r\n$8\r\nvideo_id\r\n$7\r\nvid_pel\r\n"
                    }
                    _ => b"*-1\r\n",
                };
                write_half.write_all(reply).await.unwrap();
            }
        });

        let broker = RedisStreamsBroker::new(
            format!("redis://{addr}"),
            "stream:jobs",
            "workers",
            "w2",
            false,
        )
        .unwrap()
        .with_autoclaim(Duration::from_millis(500), Duration::from_secs(10));

        let msg = broker
            .receive_job(Duration::from_millis(10))
            .await
            .unwrap()
            .expect("should recover crashed worker entry via XAUTOCLAIM");
        assert_eq!(msg.job_id, "job_pel");
        assert_eq!(msg.video_id, "vid_pel");
        assert_eq!(msg.receipt_handle.as_deref(), Some("9-0"));
        drop(broker);
        let _ = tokio::time::timeout(Duration::from_millis(200), srv_task).await;

        let cmds = seen.lock().unwrap();
        assert_eq!(cmds[1][0], "XAUTOCLAIM");
        assert_eq!(cmds[1][4], "500");
    }

    #[cfg(feature = "http-bridge")]
    #[tokio::test]
    async fn http_queue_bridge_client_blocks_imds_even_when_allow_private_true() {
        let resolver = BridgeSsrfDnsResolver {
            allow_private_urls: true,
        };
        let err = resolver
            .resolve("169.254.169.254".parse().unwrap())
            .await
            .err()
            .expect("IMDS must remain blocked even when allow_private_urls=true");
        assert!(err.to_string().contains("metadata"));

        assert!(HttpQueueBridgeBroker::new(
            "http://169.254.169.254/publish",
            None,
            None,
            None,
            true,
        )
        .is_err());

        // Private non-IMDS bridge URL is allowed when allow_private_endpoints=true.
        assert!(HttpQueueBridgeBroker::new(
            "http://127.0.0.1:9001/publish",
            None,
            None,
            None,
            true,
        )
        .is_ok());
    }

    #[cfg(feature = "redis-queue")]
    #[tokio::test]
    async fn redis_consumer_local_wake_does_not_abort_xreadgroup_socket() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let accept_count = Arc::new(AtomicUsize::new(0));
        let accept_srv = Arc::clone(&accept_count);
        let xread_started = Arc::new(Notify::new());
        let xread_started_srv = Arc::clone(&xread_started);
        let release_second = Arc::new(Notify::new());
        let release_second_srv = Arc::clone(&release_second);

        let srv = tokio::spawn(async move {
            loop {
                let Ok((sock, _)) = listener.accept().await else {
                    break;
                };
                accept_srv.fetch_add(1, Ordering::SeqCst);
                let started = Arc::clone(&xread_started_srv);
                let release = Arc::clone(&release_second_srv);
                tokio::spawn(async move {
                    let (read_half, mut write_half) = sock.into_split();
                    let mut reader = BufReader::new(read_half);
                    loop {
                        let mut hdr = String::new();
                        if reader.read_line(&mut hdr).await.unwrap_or(0) == 0 {
                            break;
                        }
                        let argc: usize = hdr.trim().trim_start_matches('*').parse().unwrap_or(0);
                        if argc == 0 {
                            continue;
                        }
                        let mut parts = Vec::with_capacity(argc);
                        for _ in 0..argc {
                            let mut len_line = String::new();
                            reader.read_line(&mut len_line).await.unwrap();
                            let len: usize =
                                len_line.trim().trim_start_matches('$').parse().unwrap();
                            let mut buf = vec![0u8; len + 2];
                            reader.read_exact(&mut buf).await.unwrap();
                            parts.push(String::from_utf8_lossy(&buf[..len]).into_owned());
                        }
                        match parts[0].as_str() {
                            "XGROUP" => {
                                let _ = write_half.write_all(b"+OK\r\n").await;
                            }
                            "XAUTOCLAIM" => {
                                let _ = write_half.write_all(b"*2\r\n$3\r\n0-0\r\n*0\r\n").await;
                            }
                            "XREADGROUP" => {
                                started.notify_one();
                                release.notified().await;
                                let _ = write_half
                                    .write_all(
                                        b"*1\r\n*2\r\n$11\r\nstream:jobs\r\n*1\r\n*2\r\n$3\r\n5-0\r\n*4\r\n$6\r\njob_id\r\n$5\r\nj_500\r\n$8\r\nvideo_id\r\n$5\r\nv_500\r\n",
                                    )
                                    .await;
                            }
                            _ => {
                                let _ = write_half.write_all(b":1\r\n").await;
                            }
                        }
                    }
                });
            }
        });

        let dir = tempfile::tempdir().unwrap();
        let meta = SqliteMetadataStore::connect_and_migrate(&format!(
            "sqlite://{}?mode=rwc",
            dir.path().join("wake.db").display()
        ))
        .await
        .unwrap();
        let durable = Arc::new(SqliteJobQueue::new(meta.pool().clone()));
        let broker = Arc::new(
            RedisStreamsBroker::new(
                format!("redis://{addr}"),
                "stream:jobs",
                "workers",
                "w-keepalive",
                false,
            )
            .unwrap(),
        );
        let queue = BrokerBackedJobQueue::new(durable, broker);

        // Start wait_until_ready, wait for XREADGROUP to enter blocking read on the server,
        // then wake locally multiple times via `wake.notify_one()`. The persistent reader socket
        // must NOT be torn down or re-accepted on wake!
        let q_wait = queue.clone();
        let wait_task = tokio::spawn(async move {
            q_wait.wait_until_ready(Duration::from_secs(2)).await;
        });
        xread_started.notified().await;
        queue.wake.notify_one();
        wait_task.await.unwrap();

        // Deliver the message on the STILL-OPEN first reader socket without reconnecting.
        release_second.notify_one();
        let next = queue
            .broker
            .receive_job(Duration::from_millis(500))
            .await
            .unwrap();
        assert_eq!(next.as_ref().map(|m| m.job_id.as_str()), Some("j_500"));
        assert!(
            accept_count.load(Ordering::SeqCst) <= 2,
            "expected cmd_conn + 1 persistent reader socket (no teardown on wake), got {}",
            accept_count.load(Ordering::SeqCst)
        );
        srv.abort();
    }

    #[cfg(feature = "redis-queue")]
    #[tokio::test]
    async fn redis_xautoclaim_batches_multiple_entries_and_evicts_expired_pending_acks() {
        use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let seen_cmds: Arc<Mutex<Vec<Vec<String>>>> = Arc::new(Mutex::new(Vec::new()));
        let seen_srv = Arc::clone(&seen_cmds);

        let srv = tokio::spawn(async move {
            let (sock, _) = listener.accept().await.unwrap();
            let (read_half, mut write_half) = sock.into_split();
            let mut reader = BufReader::new(read_half);
            loop {
                let mut hdr = String::new();
                if reader.read_line(&mut hdr).await.unwrap_or(0) == 0 {
                    break;
                }
                let argc: usize = hdr.trim().trim_start_matches('*').parse().unwrap_or(0);
                if argc == 0 {
                    continue;
                }
                let mut parts = Vec::with_capacity(argc);
                for _ in 0..argc {
                    let mut len_line = String::new();
                    reader.read_line(&mut len_line).await.unwrap();
                    let len: usize = len_line.trim().trim_start_matches('$').parse().unwrap();
                    let mut buf = vec![0u8; len + 2];
                    reader.read_exact(&mut buf).await.unwrap();
                    parts.push(String::from_utf8_lossy(&buf[..len]).into_owned());
                }
                let cmd = parts[0].as_str();
                seen_srv.lock().unwrap().push(parts.clone());
                let reply: &[u8] = match cmd {
                    "XGROUP" => b"+OK\r\n",
                    "XAUTOCLAIM" => {
                        b"*2\r\n$3\r\n0-0\r\n*2\r\n*2\r\n$3\r\n9-1\r\n*4\r\n$6\r\njob_id\r\n$4\r\npel1\r\n$8\r\nvideo_id\r\n$2\r\nv1\r\n*2\r\n$3\r\n9-2\r\n*4\r\n$6\r\njob_id\r\n$4\r\npel2\r\n$8\r\nvideo_id\r\n$2\r\nv2\r\n"
                    }
                    _ => b"*-1\r\n",
                };
                write_half.write_all(reply).await.unwrap();
            }
        });

        let broker = RedisStreamsBroker::new(
            format!("redis://{addr}"),
            "stream:jobs",
            "workers",
            "w-batch",
            false,
        )
        .unwrap()
        .with_autoclaim(Duration::from_millis(500), Duration::from_secs(60));

        let m1 = broker
            .receive_job(Duration::from_millis(20))
            .await
            .unwrap()
            .expect("first batched PEL entry");
        let m2 = broker
            .receive_job(Duration::ZERO)
            .await
            .unwrap()
            .expect("second batched PEL entry served from local autoclaim buffer");
        assert_eq!(m1.job_id, "pel1");
        assert_eq!(m2.job_id, "pel2");

        // Verify COUNT 50 was passed to XAUTOCLAIM
        {
            let cmds = seen_cmds.lock().unwrap();
            let auto = cmds.iter().find(|c| c[0] == "XAUTOCLAIM").unwrap();
            assert_eq!(auto.last().map(String::as_str), Some("50"));
        }

        // Verify expired pending_acks eviction helper prunes stale receipts
        let dir = tempfile::tempdir().unwrap();
        let meta = SqliteMetadataStore::connect_and_migrate(&format!(
            "sqlite://{}?mode=rwc",
            dir.path().join("acks.db").display()
        ))
        .await
        .unwrap();
        let queue = BrokerBackedJobQueue::new(
            Arc::new(SqliteJobQueue::new(meta.pool().clone())),
            Arc::new(broker),
        );
        queue.insert_pending_ack_for_test(
            "old-job",
            "1-0",
            Instant::now() - Duration::from_secs(7200),
        );
        queue.insert_pending_ack_for_test("fresh-job", "2-0", Instant::now());
        queue.prune_expired_pending_acks();
        assert_eq!(queue.pending_ack_len(), 1);
        srv.abort();
    }
}
