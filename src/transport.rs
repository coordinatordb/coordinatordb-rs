//! Pluggable low-level [`Transport`] trait, middleware helpers, and opt-in safe [`RetryTransport`].

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::error::{Error, Result};
use crate::options::RetryPolicy;
use crate::tsv::ByteStream;

/// Boxed future alias used by object-safe [`Transport`] methods.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Result returned by [`Transport::ping`] and [`crate::Client::ping`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PingResult {
    /// Always `true` on a successful ping response.
    pub ok: bool,
    /// Trimmed response body text (defaults to `"Ok."` if the 200 OK body is empty).
    pub message: String,
    /// Elapsed round-trip latency of the successful ping attempt.
    pub latency: Duration,
    /// Base URL of the responding endpoint (e.g. `"http://127.0.0.1:24702"`).
    pub endpoint: String,
}

/// Stateful HTTP session parameters attached to a transport request.
#[derive(Debug, Clone)]
pub struct SessionParams {
    /// Session ID (`[A-Za-z0-9._-]`, 1–128 chars).
    pub session_id: String,
    /// Server-side idle session timeout in positive integer seconds.
    pub timeout_secs: u64,
    /// `false` on the initial request creating the session; `true` on subsequent requests (`session_check=1`).
    pub check: bool,
}

/// Low-level SQL query/statement request passed to [`Transport::execute`].
#[derive(Debug, Clone)]
pub struct TransportRequest {
    /// Target database (omitted by server transport when `session.check == true`).
    pub database: String,
    /// SQL statement text.
    pub sql: String,
    /// Named `param_<name>` HTTP query parameters (already encoded via `format_http_param`).
    pub params: BTreeMap<String, String>,
    /// When `true`, send via HTTP `GET /?query=...` (safe for read-only retries/failover).
    pub read_only: bool,
    /// Optional stateful session parameters.
    pub session: Option<SessionParams>,
    /// Optional per-request timeout.
    pub timeout: Option<Duration>,
    /// Extra per-request / per-session headers.
    pub headers: BTreeMap<String, String>,
    /// Validated per-query CoordinatorDB `SETTINGS` emitted as URL query params `&<name>=<val>`.
    pub settings: BTreeMap<String, String>,
    /// When `true`, send `Accept-Encoding: gzip` and transparently decompress gzip responses.
    pub compression: bool,
    /// Optional query correlation ID sent via `X-CoordinatorDB-Query-Id`.
    pub query_id: Option<String>,
}

/// Low-level streaming `INSERT ... FORMAT <fmt>` request passed to [`Transport::insert`].
pub struct InsertRequest {
    /// Target database (omitted when `session.check == true`).
    pub database: String,
    /// `INSERT INTO ... FORMAT <fmt>` header SQL (sent as `?query=...`).
    pub query: String,
    /// Optional named `param_<name>` query parameters.
    pub params: BTreeMap<String, String>,
    /// Optional stateful session parameters.
    pub session: Option<SessionParams>,
    /// Optional per-request timeout.
    pub timeout: Option<Duration>,
    /// Extra headers.
    pub headers: BTreeMap<String, String>,
    /// Validated per-query CoordinatorDB `SETTINGS` emitted as URL query params `&<name>=<val>`.
    pub settings: BTreeMap<String, String>,
    /// Optional query correlation ID sent via `X-CoordinatorDB-Query-Id`.
    pub query_id: Option<String>,
    /// Streaming request body chunks.
    pub body: ByteStream,
}

impl std::fmt::Debug for InsertRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InsertRequest")
            .field("database", &self.database)
            .field("query", &self.query)
            .field("session", &self.session)
            .field("timeout", &self.timeout)
            .field("settings", &self.settings)
            .field("query_id", &self.query_id)
            .finish()
    }
}

/// Response metadata attached to [`crate::QueryResult`], [`crate::ExecResult`],
/// [`crate::InsertResult`], and [`crate::ExportResult`] (`CLIENT_CONTRACT.md` §9.3).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ResponseMeta {
    /// Base URL of the responding CoordinatorDB node (e.g. `"http://127.0.0.1:24702"`).
    pub endpoint: String,
    /// End-to-end elapsed duration of the request/execution.
    pub duration: Duration,
    /// HTTP status code returned by the server (e.g. `200`).
    pub http_status: u16,
    /// Parsed `X-CoordinatorDB-In-Transaction` response header (`Some(true/false)` inside sessions).
    pub in_transaction: Option<bool>,
    /// Resolved query correlation ID (server-echoed `X-CoordinatorDB-Query-Id` or sent `query_id`).
    pub query_id: Option<String>,
}

/// Streaming response returned by [`Transport::execute`].
pub struct TransportResponse {
    /// HTTP status code (`200`).
    pub status: u16,
    /// Response `Content-Type` header value.
    pub content_type: String,
    /// Base URL of the responding CoordinatorDB endpoint.
    pub endpoint: String,
    /// Parsed `X-CoordinatorDB-In-Transaction` response header (`Some(true/false)` on session responses).
    pub in_transaction: Option<bool>,
    /// Resolved query correlation ID (server-echoed `X-CoordinatorDB-Query-Id` or sent `query_id`).
    pub query_id: Option<String>,
    /// Streaming HTTP response body bytes.
    pub body: ByteStream,
}

impl std::fmt::Debug for TransportResponse {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TransportResponse")
            .field("status", &self.status)
            .field("content_type", &self.content_type)
            .field("endpoint", &self.endpoint)
            .field("in_transaction", &self.in_transaction)
            .field("query_id", &self.query_id)
            .finish()
    }
}

/// Response returned by [`Transport::insert`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransportInsertResponse {
    /// HTTP status code (`200`).
    pub status: u16,
    /// Base URL of the responding CoordinatorDB endpoint.
    pub endpoint: String,
    /// Parsed `X-CoordinatorDB-In-Transaction` response header when present.
    pub in_transaction: Option<bool>,
    /// Resolved query correlation ID (server-echoed `X-CoordinatorDB-Query-Id` or sent `query_id`).
    pub query_id: Option<String>,
}

/// Pluggable low-level transport interface for CoordinatorDB HTTP communication.
///
/// Users can wrap the built-in [`crate::HttpTransport`] with custom middleware
/// (OpenTelemetry tracing, metrics, structured logging, or unit-test mocks).
pub trait Transport: Send + Sync + std::fmt::Debug {
    /// Checks server reachability (`GET /ping` without auth, or `GET /` when credentials are configured).
    fn ping(&self, timeout: Option<Duration>) -> BoxFuture<'_, Result<PingResult>>;

    /// Executes a SQL query or statement and returns a streaming [`TransportResponse`].
    fn execute(&self, req: TransportRequest) -> BoxFuture<'_, Result<TransportResponse>>;

    /// Executes a streaming `POST /?query=INSERT+...+FORMAT+<fmt>` request.
    fn insert(&self, req: InsertRequest) -> BoxFuture<'_, Result<TransportInsertResponse>>;

    /// Closes a stateful HTTP session (`POST /?session_id=<id>&session_close=1`),
    /// forwarding session headers so reverse proxies / auth gateways stay consistent.
    fn close_session(
        &self,
        session_id: String,
        headers: BTreeMap<String, String>,
        timeout: Option<Duration>,
    ) -> BoxFuture<'_, Result<()>>;

    /// Drops cached state (e.g. idle connections / session pins).
    fn close(&self) -> BoxFuture<'_, Result<()>> {
        Box::pin(async { Ok(()) })
    }
}

/// Middleware wrapper retrying ONLY safe/idempotent operations (`ping` and stateless `read_only` `GET`)
/// with exponential backoff + jitter.
///
/// Mutating `POST` writes, streaming `insert`, and stateful session requests are NEVER retried automatically.
#[derive(Debug)]
pub struct RetryTransport {
    inner: Arc<dyn Transport>,
    policy: RetryPolicy,
}

impl RetryTransport {
    /// Wraps an inner transport with the given [`RetryPolicy`].
    pub fn new(inner: Arc<dyn Transport>, policy: RetryPolicy) -> Self {
        Self { inner, policy }
    }

    fn backoff_delay(&self, attempt: u32) -> Duration {
        let base_ms = self.policy.base_delay.as_millis().max(1) as u64;
        let max_ms = self.policy.max_delay.as_millis().max(base_ms as u128) as u64;
        let exp = base_ms.saturating_mul(1u64.checked_shl(attempt.min(16)).unwrap_or(u64::MAX));
        let capped = exp.min(max_ms);
        let jitter = jitter_fraction();
        let ms = ((capped as f64) * (0.5 + 0.5 * jitter)).round() as u64;
        Duration::from_millis(ms.max(1))
    }

    fn retry_delay(&self, attempt: u32, err: &Error) -> Duration {
        if let Some(ra) = err.as_server().and_then(|s| s.retry_after) {
            if !self.policy.max_delay.is_zero() {
                return ra.min(self.policy.max_delay);
            }
            return ra;
        }
        self.backoff_delay(attempt)
    }
}

impl Transport for RetryTransport {
    fn ping(&self, timeout: Option<Duration>) -> BoxFuture<'_, Result<PingResult>> {
        Box::pin(async move {
            let deadline = timeout.filter(|d| !d.is_zero()).map(|d| Instant::now() + d);
            let mut attempt = 0u32;
            loop {
                let attempt_timeout = match deadline {
                    Some(dl) => match dl.checked_duration_since(Instant::now()) {
                        Some(rem) if !rem.is_zero() => Some(rem),
                        _ => return Err(Error::Timeout("ping deadline exceeded".to_string())),
                    },
                    None => timeout,
                };
                match self.inner.ping(attempt_timeout).await {
                    Ok(res) => return Ok(res),
                    Err(err) if attempt < self.policy.max_retries && should_retry_safe(&err) => {
                        let delay = self.retry_delay(attempt, &err);
                        if let Some(dl) = deadline {
                            let rem = dl.checked_duration_since(Instant::now());
                            if rem.map_or(true, |r| delay >= r) {
                                return Err(err);
                            }
                        }
                        attempt += 1;
                        if !delay.is_zero() {
                            tokio::time::sleep(delay).await;
                        }
                    }
                    Err(err) => return Err(err),
                }
            }
        })
    }

    fn execute(&self, req: TransportRequest) -> BoxFuture<'_, Result<TransportResponse>> {
        Box::pin(async move {
            // Contract §6: ONLY stateless ReadOnly GET queries may be retried automatically.
            let can_retry = req.read_only && req.session.is_none() && self.policy.max_retries > 0;
            if !can_retry {
                return self.inner.execute(req).await;
            }
            let deadline = req
                .timeout
                .filter(|d| !d.is_zero())
                .map(|d| Instant::now() + d);
            let mut attempt = 0u32;
            loop {
                let mut attempt_req = req.clone();
                if let Some(dl) = deadline {
                    match dl.checked_duration_since(Instant::now()) {
                        Some(rem) if !rem.is_zero() => attempt_req.timeout = Some(rem),
                        _ => {
                            return Err(Error::Timeout("request deadline exceeded".to_string()));
                        }
                    }
                }
                match self.inner.execute(attempt_req).await {
                    Ok(resp) => return Ok(resp),
                    Err(err) if attempt < self.policy.max_retries && should_retry_safe(&err) => {
                        let delay = self.retry_delay(attempt, &err);
                        if let Some(dl) = deadline {
                            let rem = dl.checked_duration_since(Instant::now());
                            if rem.map_or(true, |r| delay >= r) {
                                return Err(err);
                            }
                        }
                        attempt += 1;
                        if !delay.is_zero() {
                            tokio::time::sleep(delay).await;
                        }
                    }
                    Err(err) => return Err(err),
                }
            }
        })
    }

    fn insert(&self, req: InsertRequest) -> BoxFuture<'_, Result<TransportInsertResponse>> {
        // Streaming inserts are mutating and non-replayable; never retry automatically.
        self.inner.insert(req)
    }

    fn close_session(
        &self,
        session_id: String,
        headers: BTreeMap<String, String>,
        timeout: Option<Duration>,
    ) -> BoxFuture<'_, Result<()>> {
        self.inner.close_session(session_id, headers, timeout)
    }

    fn close(&self) -> BoxFuture<'_, Result<()>> {
        self.inner.close()
    }
}

fn should_retry_safe(err: &Error) -> bool {
    match err {
        Error::Server(s) => s.is_retryable() || s.http_status == 502,
        Error::Connection { .. } | Error::Timeout(_) => true,
        _ => false,
    }
}

pub(crate) fn jitter_fraction() -> f64 {
    let mut buf = [0u8; 4];
    if getrandom::getrandom(&mut buf).is_ok() {
        let v = u32::from_ne_bytes(buf);
        (v as f64) / (u32::MAX as f64)
    } else {
        0.5
    }
}
