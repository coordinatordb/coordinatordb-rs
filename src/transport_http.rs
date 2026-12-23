//! Production HTTP/1.1 + Rustls transport built on `hyper` 1.x with keep-alive pooling,
//! zero automatic redirects, explicit TLS 1.2+, custom CA & mTLS, pre-connect vs post-connect
//! cluster failover, and TTL-bounded sticky session pinning.

use std::collections::BTreeMap;
use std::fs;
use std::io::BufReader;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant, SystemTime};

use base64::Engine as _;
use bytes::Bytes;
use futures_core::Stream;
#[cfg(feature = "gzip")]
use http::header::ACCEPT_ENCODING;
use http::header::{
    HeaderName, HeaderValue, AUTHORIZATION, CONTENT_ENCODING, CONTENT_TYPE, RETRY_AFTER, USER_AGENT,
};
use http::{Method, Request, StatusCode};
use http_body::{Body, Frame};
use http_body_util::{BodyExt, Full, StreamBody};
use hyper::body::Incoming;
use hyper_rustls::HttpsConnector;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::client::legacy::Client as HyperClient;
use hyper_util::rt::TokioExecutor;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use rustls::{ClientConfig, DigitallySignedStruct, RootCertStore, SignatureScheme};

use crate::error::{parse_retry_after, parse_server_error, Error, Result};
use crate::options::{
    merge_headers_case_insensitive, validate_query_id, validate_settings, Endpoint, Options,
    TlsConfig,
};
use crate::transport::{
    BoxFuture, InsertRequest, PingResult, SessionParams, Transport, TransportInsertResponse,
    TransportRequest, TransportResponse,
};
use crate::tsv::ByteStream;

const MAX_SESSION_PINS: usize = 4096;
const DEFAULT_PIN_TTL: Duration = Duration::from_secs(600);
const MAX_ERROR_BODY_BYTES: usize = 1024 * 1024; // 1 MiB cap for error bodies
const QUERY_ID_HEADER: &str = "X-CoordinatorDB-Query-Id";

type BoxBody = http_body_util::combinators::UnsyncBoxBody<Bytes, std::io::Error>;

#[derive(Debug, Default, Clone)]
struct EndpointHealth {
    unhealthy_until: Option<Instant>,
    consecutive_failures: u32,
}

/// Health-aware per-endpoint cooldown circuit breaker (`CLIENT_CONTRACT.md` §2.0).
///
/// Tracks per-endpoint `unhealthy_until` timestamps and consecutive failure counters:
/// - Skips cooled-down endpoints while healthy endpoints exist (avoiding wasted dials).
/// - Half-open probe fallback: when ALL endpoints are in cooldown, probes starting from the
///   endpoint whose cooldown expires soonest.
/// - Any successful response on an endpoint immediately clears its cooldown & failure counter.
#[derive(Debug)]
struct EndpointHealthTracker {
    states: Mutex<Vec<EndpointHealth>>,
    cooldown: Duration,
    count: usize,
}

impl EndpointHealthTracker {
    fn new(count: usize, cooldown: Duration) -> Self {
        Self {
            states: Mutex::new(vec![EndpointHealth::default(); count]),
            cooldown,
            count,
        }
    }

    fn is_enabled(&self) -> bool {
        self.count > 1 && !self.cooldown.is_zero()
    }

    fn record_success(&self, idx: usize) {
        let mut states = self.states.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(st) = states.get_mut(idx) {
            st.unhealthy_until = None;
            st.consecutive_failures = 0;
        }
    }

    fn record_failure(&self, idx: usize, retry_after: Option<Duration>) {
        if !self.is_enabled() {
            return;
        }
        let dur = self.cooldown.max(retry_after.unwrap_or(Duration::ZERO));
        if dur.is_zero() {
            return;
        }
        let until = Instant::now() + dur;
        let mut states = self.states.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(st) = states.get_mut(idx) {
            st.consecutive_failures = st.consecutive_failures.saturating_add(1);
            st.unhealthy_until = Some(match st.unhealthy_until {
                Some(prev) if prev > until => prev,
                _ => until,
            });
        }
    }

    fn candidate_order(&self, start: usize) -> Vec<usize> {
        if self.count == 0 {
            return Vec::new();
        }
        if !self.is_enabled() {
            return (0..self.count)
                .map(|offset| (start + offset) % self.count)
                .collect();
        }
        let states = self.states.lock().unwrap_or_else(|e| e.into_inner());
        let now = Instant::now();
        let mut healthy = Vec::with_capacity(self.count);
        let mut cooled = Vec::with_capacity(self.count);
        for offset in 0..self.count {
            let idx = (start + offset) % self.count;
            match states.get(idx).and_then(|s| s.unhealthy_until) {
                Some(until) if until > now => cooled.push((idx, until, offset)),
                _ => healthy.push(idx),
            }
        }
        if !healthy.is_empty() {
            return healthy;
        }
        // Half-open probe fallback: all endpoints are in cooldown; probe soonest-expiring first.
        cooled.sort_by_key(|&(_, until, offset)| (until, offset));
        cooled.into_iter().map(|(idx, _, _)| idx).collect()
    }

    fn clear(&self) {
        let mut states = self.states.lock().unwrap_or_else(|e| e.into_inner());
        for st in states.iter_mut() {
            st.unhealthy_until = None;
            st.consecutive_failures = 0;
        }
    }
}

/// TTL-bounded sticky session-to-endpoint pin store (prevents unbounded memory growth).
#[derive(Debug)]
struct SessionPinStore {
    entries: Mutex<BTreeMap<String, (usize, Instant)>>,
    ttl: Duration,
    max_entries: usize,
}

impl SessionPinStore {
    fn new(session_timeout_secs: u64) -> Self {
        let ttl = Duration::from_secs(session_timeout_secs.saturating_mul(2).max(60))
            .max(DEFAULT_PIN_TTL);
        Self {
            entries: Mutex::new(BTreeMap::new()),
            ttl,
            max_entries: MAX_SESSION_PINS,
        }
    }

    fn get_and_touch(&self, session_id: &str) -> Option<usize> {
        let mut map = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        let now = Instant::now();
        if let Some((idx, exp)) = map.get_mut(session_id) {
            if *exp > now {
                *exp = now + self.ttl;
                return Some(*idx);
            }
            map.remove(session_id);
        }
        None
    }

    fn pin(&self, session_id: &str, endpoint_idx: usize) {
        let mut map = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        let now = Instant::now();
        if map.len() >= self.max_entries {
            map.retain(|_, (_, exp)| *exp > now);
            if map.len() >= self.max_entries {
                // Evict oldest expiring entry.
                if let Some(oldest_key) = map
                    .iter()
                    .min_by_key(|(_, (_, exp))| *exp)
                    .map(|(k, _)| k.clone())
                {
                    map.remove(&oldest_key);
                }
            }
        }
        map.insert(session_id.to_string(), (endpoint_idx, now + self.ttl));
    }

    fn forget(&self, session_id: &str) {
        let mut map = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        map.remove(session_id);
    }

    fn clear(&self) {
        let mut map = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        map.clear();
    }
}

/// Connector wrapper enforcing `connect_timeout` across BOTH TCP dial and TLS handshake.
#[derive(Clone)]
struct TimeoutConnector<C> {
    inner: C,
    timeout: Option<Duration>,
}

impl<C> tower_service::Service<http::Uri> for TimeoutConnector<C>
where
    C: tower_service::Service<http::Uri> + Clone + Send + 'static,
    C::Response: Send,
    C::Future: Send + 'static,
    C::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    type Response = C::Response;
    type Error = Box<dyn std::error::Error + Send + Sync>;
    type Future = Pin<
        Box<
            dyn std::future::Future<Output = std::result::Result<Self::Response, Self::Error>>
                + Send,
        >,
    >;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
        self.inner.poll_ready(cx).map_err(Into::into)
    }

    fn call(&mut self, dst: http::Uri) -> Self::Future {
        let fut = self.inner.call(dst);
        let timeout = self.timeout;
        Box::pin(async move {
            match timeout {
                Some(dur) => match tokio::time::timeout(dur, fut).await {
                    Ok(res) => res.map_err(Into::into),
                    Err(_) => Err(Box::new(std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        "connect / TLS handshake timed out",
                    ))
                        as Box<dyn std::error::Error + Send + Sync>),
                },
                None => fut.await.map_err(Into::into),
            }
        })
    }
}

/// Built-in HTTP/1.1 + Rustls transport implementing [`Transport`].
pub struct HttpTransport {
    client: HyperClient<TimeoutConnector<HttpsConnector<HttpConnector>>, BoxBody>,
    endpoints: Vec<Endpoint>,
    active_endpoint: AtomicUsize,
    health: EndpointHealthTracker,
    pins: SessionPinStore,
    user_agent: String,
    basic_auth: Option<String>,
    static_headers: BTreeMap<String, String>,
    default_query_timeout: Option<Duration>,
    ping_timeout: Duration,
}

impl std::fmt::Debug for HttpTransport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HttpTransport")
            .field("endpoints", &self.endpoints)
            .field(
                "active_endpoint",
                &self.active_endpoint.load(Ordering::Relaxed),
            )
            .field("health", &self.health)
            .field("user_agent", &self.user_agent)
            .field("has_auth", &self.basic_auth.is_some())
            .finish()
    }
}

impl HttpTransport {
    /// Builds a new [`HttpTransport`] from validated [`Options`].
    pub fn new(opts: &Options) -> Result<Self> {
        let endpoints = opts.resolve_endpoints()?;
        let tls_config = build_rustls_config(&opts.tls)?;

        let connect_timeout = (!opts.connect_timeout.is_zero()).then_some(opts.connect_timeout);

        let mut http_connector = HttpConnector::new();
        http_connector.enforce_http(false);
        http_connector.set_nodelay(true);
        if let Some(ct) = connect_timeout {
            http_connector.set_connect_timeout(Some(ct));
        }

        let https_connector = hyper_rustls::HttpsConnectorBuilder::new()
            .with_tls_config(tls_config)
            .https_or_http()
            .enable_http1()
            .wrap_connector(http_connector);

        let connector = TimeoutConnector {
            inner: https_connector,
            timeout: connect_timeout,
        };

        let client = HyperClient::builder(TokioExecutor::new())
            .pool_idle_timeout(Duration::from_secs(90))
            .pool_max_idle_per_host(32)
            .http1_title_case_headers(false)
            .build(connector);

        let basic_auth = if opts.auth.is_configured() {
            let raw = format!("{}:{}", opts.auth.username, opts.auth.password);
            let encoded = base64::engine::general_purpose::STANDARD.encode(raw.as_bytes());
            Some(format!("Basic {encoded}"))
        } else {
            None
        };

        let endpoint_count = endpoints.len();
        Ok(Self {
            client,
            endpoints,
            active_endpoint: AtomicUsize::new(0),
            health: EndpointHealthTracker::new(endpoint_count, opts.failover_cooldown),
            pins: SessionPinStore::new(opts.session_timeout_secs),
            user_agent: opts.effective_user_agent().to_string(),
            basic_auth,
            static_headers: opts.headers.clone(),
            default_query_timeout: opts.query_timeout.filter(|d| !d.is_zero()),
            ping_timeout: opts.effective_ping_timeout(),
        })
    }

    /// Returns the resolved endpoints configured on this transport.
    pub fn endpoints(&self) -> &[Endpoint] {
        &self.endpoints
    }

    fn endpoint_order(&self, session: Option<&SessionParams>) -> Vec<usize> {
        let count = self.endpoints.len();
        if count == 0 {
            return Vec::new();
        }
        if let Some(sess) = session {
            if let Some(pinned) = self.pins.get_and_touch(&sess.session_id) {
                if pinned < count {
                    return vec![pinned];
                }
            }
            // If session_check=1 and we have no pin, try active endpoint only (session belongs to one node).
            if sess.check {
                return vec![self.active_endpoint.load(Ordering::Relaxed) % count];
            }
        }
        let start = self.active_endpoint.load(Ordering::Relaxed) % count;
        self.health.candidate_order(start)
    }

    #[allow(clippy::too_many_arguments)]
    fn build_request(
        &self,
        method: Method,
        uri: &str,
        extra_headers: &BTreeMap<String, String>,
        content_type: Option<&str>,
        include_auth: bool,
        accept_gzip: bool,
        query_id: Option<&str>,
        body: BoxBody,
    ) -> Result<Request<BoxBody>> {
        let mut builder = Request::builder().method(method).uri(uri);

        // Merge headers case-insensitively: defaults < static < per-request/session < explicit query_id.
        let mut base = BTreeMap::new();
        base.insert(USER_AGENT.as_str().to_string(), self.user_agent.clone());
        if let Some(ct) = content_type {
            base.insert(CONTENT_TYPE.as_str().to_string(), ct.to_string());
        }
        if include_auth {
            if let Some(auth) = &self.basic_auth {
                base.insert(AUTHORIZATION.as_str().to_string(), auth.clone());
            }
        }
        #[cfg(feature = "gzip")]
        if accept_gzip {
            base.insert(ACCEPT_ENCODING.as_str().to_string(), "gzip".to_string());
        }
        #[cfg(not(feature = "gzip"))]
        let _ = accept_gzip;

        let mut override_headers = BTreeMap::new();
        if let Some(qid) = query_id {
            validate_query_id(qid)?;
            override_headers.insert(QUERY_ID_HEADER.to_string(), qid.to_string());
        }

        let merged = merge_headers_case_insensitive([
            &base,
            &self.static_headers,
            extra_headers,
            &override_headers,
        ]);
        for (k, v) in merged {
            // Never attach Authorization on unauthenticated /ping unless explicitly requested.
            if !include_auth && k.eq_ignore_ascii_case(AUTHORIZATION.as_str()) {
                continue;
            }
            let name = HeaderName::from_bytes(k.as_bytes()).map_err(|e| {
                Error::InvalidConfig(format!("invalid HTTP header name {k:?}: {e}"))
            })?;
            let value = HeaderValue::from_str(&v).map_err(|e| {
                Error::InvalidConfig(format!("invalid HTTP header value for {k:?}: {e}"))
            })?;
            builder = builder.header(name, value);
        }

        builder
            .body(body)
            .map_err(|e| Error::Protocol(format!("failed building HTTP request: {e}")))
    }

    async fn send_with_deadline(
        &self,
        req: Request<BoxBody>,
        deadline: Option<Instant>,
    ) -> Result<http::Response<Incoming>> {
        let fut = self.client.request(req);
        let res = run_with_deadline(deadline, fut).await?;
        res.map_err(|err| {
            let dial_failed = err.is_connect();
            let timed_out = error_chain_is_timeout(&err);
            Error::Connection {
                message: err.to_string(),
                dial_failed,
                timed_out,
                source: Some(Box::new(err)),
            }
        })
    }

    async fn ping_single(&self, idx: usize, timeout: Option<Duration>) -> Result<PingResult> {
        let start = Instant::now();
        let ep = &self.endpoints[idx];
        let use_auth_liveness = self.basic_auth.is_some();
        let uri = if use_auth_liveness {
            format!("{}/", ep.base_url())
        } else {
            format!("{}/ping", ep.base_url())
        };
        let req = self.build_request(
            Method::GET,
            &uri,
            &BTreeMap::new(),
            None,
            use_auth_liveness,
            false,
            None,
            empty_body(),
        )?;
        let deadline = make_deadline(timeout.or(Some(self.ping_timeout)));
        let resp = self.send_with_deadline(req, deadline).await?;
        let status = resp.status();
        check_not_redirect(status)?;
        let gzip_encoded = is_gzip_encoded(resp.headers());
        if status.is_success() {
            let body = read_limited_body_with_deadline(resp.into_body(), 4096, deadline).await?;
            let body = maybe_decompress_bytes(gzip_encoded, body, 4096)?;
            let trimmed = String::from_utf8_lossy(&body).trim().to_string();
            let message = if trimmed.is_empty() {
                "Ok.".to_string()
            } else {
                trimmed
            };
            return Ok(PingResult {
                ok: true,
                message,
                latency: start.elapsed(),
                endpoint: ep.base_url(),
            });
        }
        let in_tx = parse_in_transaction_header(resp.headers());
        let retry_after = parse_retry_after_header(resp.headers());
        let body =
            read_limited_body_with_deadline(resp.into_body(), MAX_ERROR_BODY_BYTES, deadline)
                .await?;
        let body = maybe_decompress_bytes(gzip_encoded, body, MAX_ERROR_BODY_BYTES)?;
        let body_str = String::from_utf8_lossy(&body);
        Err(Error::Server(
            parse_server_error(status.as_u16(), &body_str, in_tx).with_retry_after(retry_after),
        ))
    }

    async fn execute_single(
        &self,
        idx: usize,
        req: &TransportRequest,
    ) -> Result<TransportResponse> {
        validate_settings(&req.settings)?;
        if let Some(qid) = req.query_id.as_deref() {
            validate_query_id(qid)?;
        }

        let ep = &self.endpoints[idx];
        let mut query_pairs: Vec<(String, String)> = Vec::new();

        // Contract §1.2 & §3: omit `database` when `session_check=1` so `USE <db>` persists.
        let omit_db = req.session.as_ref().is_some_and(|s| s.check);
        if !omit_db && !req.database.is_empty() {
            query_pairs.push(("database".to_string(), req.database.clone()));
        }
        if let Some(sess) = &req.session {
            query_pairs.push(("session_id".to_string(), sess.session_id.clone()));
            query_pairs.push(("session_timeout".to_string(), sess.timeout_secs.to_string()));
            if sess.check {
                query_pairs.push(("session_check".to_string(), "1".to_string()));
            }
        }
        for (k, v) in &req.params {
            if k.is_empty() {
                return Err(Error::InvalidConfig(
                    "HTTP query parameter name cannot be empty".to_string(),
                ));
            }
            query_pairs.push((format!("param_{k}"), v.clone()));
        }
        for (k, v) in &req.settings {
            query_pairs.push((k.clone(), v.clone()));
        }

        let (method, body, content_type) = if req.read_only {
            query_pairs.push(("query".to_string(), req.sql.clone()));
            (Method::GET, empty_body(), None)
        } else {
            (
                Method::POST,
                full_body(Bytes::from(req.sql.clone().into_bytes())),
                Some("text/plain; charset=utf-8"),
            )
        };

        let uri = build_uri(ep, &query_pairs);
        let http_req = self.build_request(
            method,
            &uri,
            &req.headers,
            content_type,
            true,
            req.compression,
            req.query_id.as_deref(),
            body,
        )?;
        let deadline = make_deadline(req.timeout.or(self.default_query_timeout));
        let resp = self.send_with_deadline(http_req, deadline).await?;

        let status = resp.status();
        check_not_redirect(status)?;
        let in_transaction = parse_in_transaction_header(resp.headers());
        let retry_after = parse_retry_after_header(resp.headers());
        let gzip_encoded = is_gzip_encoded(resp.headers());
        let resolved_query_id =
            parse_query_id_header(resp.headers()).or_else(|| req.query_id.clone());
        let content_type_hdr = resp
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_string();

        // Pin stateful session ONLY after receiving a server response (Contract §2.0 / H-7).
        if let Some(sess) = &req.session {
            if status.is_success() || in_transaction.is_some() {
                self.pins.pin(&sess.session_id, idx);
            }
        }

        if !status.is_success() {
            let err_bytes =
                read_limited_body_with_deadline(resp.into_body(), MAX_ERROR_BODY_BYTES, deadline)
                    .await?;
            let err_bytes = maybe_decompress_bytes(gzip_encoded, err_bytes, MAX_ERROR_BODY_BYTES)?;
            let err_text = String::from_utf8_lossy(&err_bytes);
            return Err(Error::Server(
                parse_server_error(status.as_u16(), &err_text, in_transaction)
                    .with_retry_after(retry_after),
            ));
        }

        let raw_stream = incoming_to_byte_stream(resp.into_body(), deadline);
        let body_stream = maybe_decompress_stream(gzip_encoded, raw_stream)?;

        Ok(TransportResponse {
            status: status.as_u16(),
            content_type: content_type_hdr,
            endpoint: ep.base_url(),
            in_transaction,
            query_id: resolved_query_id,
            body: body_stream,
        })
    }
}

impl Transport for HttpTransport {
    fn ping(&self, timeout: Option<Duration>) -> BoxFuture<'_, Result<PingResult>> {
        Box::pin(async move {
            let order = self.endpoint_order(None);
            let mut last_err = None;
            for idx in order {
                match self.ping_single(idx, timeout).await {
                    Ok(res) => {
                        self.health.record_success(idx);
                        self.active_endpoint.store(idx, Ordering::Relaxed);
                        return Ok(res);
                    }
                    Err(err) => {
                        if is_cooldown_eligible_error(&err, true) {
                            let retry_after = err.as_server().and_then(|s| s.retry_after);
                            self.health.record_failure(idx, retry_after);
                        }
                        let failover = should_failover_error(&err, true);
                        last_err = Some(err);
                        if !failover {
                            break;
                        }
                    }
                }
            }
            Err(last_err.unwrap_or_else(|| Error::Connection {
                message: "no endpoints configured".to_string(),
                dial_failed: true,
                timed_out: false,
                source: None,
            }))
        })
    }

    fn execute(&self, req: TransportRequest) -> BoxFuture<'_, Result<TransportResponse>> {
        Box::pin(async move {
            let order = self.endpoint_order(req.session.as_ref());
            let mut last_err = None;
            for idx in order {
                match self.execute_single(idx, &req).await {
                    Ok(resp) => {
                        self.health.record_success(idx);
                        self.active_endpoint.store(idx, Ordering::Relaxed);
                        return Ok(resp);
                    }
                    Err(err) => {
                        if is_cooldown_eligible_error(&err, req.read_only) {
                            let retry_after = err.as_server().and_then(|s| s.retry_after);
                            self.health.record_failure(idx, retry_after);
                        }
                        let can_failover = req.session.as_ref().map_or(true, |s| !s.check)
                            && should_failover_error(&err, req.read_only);
                        last_err = Some(err);
                        if !can_failover {
                            break;
                        }
                    }
                }
            }
            Err(last_err.unwrap_or_else(|| Error::Connection {
                message: "no endpoints configured".to_string(),
                dial_failed: true,
                timed_out: false,
                source: None,
            }))
        })
    }

    fn insert(&self, req: InsertRequest) -> BoxFuture<'_, Result<TransportInsertResponse>> {
        Box::pin(async move {
            validate_settings(&req.settings)?;
            if let Some(qid) = req.query_id.as_deref() {
                validate_query_id(qid)?;
            }

            let order = self.endpoint_order(req.session.as_ref());
            if order.is_empty() {
                return Err(Error::Connection {
                    message: "no endpoints configured".to_string(),
                    dial_failed: true,
                    timed_out: false,
                    source: None,
                });
            }

            let mut query_pairs: Vec<(String, String)> = Vec::new();
            let omit_db = req.session.as_ref().is_some_and(|s| s.check);
            if !omit_db && !req.database.is_empty() {
                query_pairs.push(("database".to_string(), req.database.clone()));
            }
            if let Some(sess) = &req.session {
                query_pairs.push(("session_id".to_string(), sess.session_id.clone()));
                query_pairs.push(("session_timeout".to_string(), sess.timeout_secs.to_string()));
                if sess.check {
                    query_pairs.push(("session_check".to_string(), "1".to_string()));
                }
            }
            for (k, v) in &req.params {
                if k.is_empty() {
                    return Err(Error::InvalidConfig(
                        "HTTP query parameter name cannot be empty".to_string(),
                    ));
                }
                query_pairs.push((format!("param_{k}"), v.clone()));
            }
            for (k, v) in &req.settings {
                query_pairs.push((k.clone(), v.clone()));
            }
            query_pairs.push(("query".to_string(), req.query));

            let shared_body = Arc::new(Mutex::new(req.body));
            let body_consumed = Arc::new(AtomicBool::new(false));
            let deadline = make_deadline(req.timeout.or(self.default_query_timeout));
            let can_failover_session = req.session.as_ref().map_or(true, |s| !s.check);
            let mut last_err = None;

            for idx in order {
                let ep = &self.endpoints[idx];
                let uri = build_uri(ep, &query_pairs);
                let body =
                    shared_stream_to_box_body(Arc::clone(&shared_body), Arc::clone(&body_consumed));
                let http_req = self.build_request(
                    Method::POST,
                    &uri,
                    &req.headers,
                    Some("application/octet-stream"),
                    true,
                    false,
                    req.query_id.as_deref(),
                    body,
                )?;
                match self.send_with_deadline(http_req, deadline).await {
                    Ok(resp) => {
                        let status = resp.status();
                        check_not_redirect(status)?;
                        let in_transaction = parse_in_transaction_header(resp.headers());
                        let retry_after = parse_retry_after_header(resp.headers());
                        let gzip_encoded = is_gzip_encoded(resp.headers());
                        let resolved_query_id =
                            parse_query_id_header(resp.headers()).or_else(|| req.query_id.clone());

                        // Post-response session pinning (never pin before server responds).
                        if let Some(sess) = &req.session {
                            if status.is_success() || in_transaction.is_some() {
                                self.pins.pin(&sess.session_id, idx);
                            }
                        }

                        if !status.is_success() {
                            let err_bytes = read_limited_body_with_deadline(
                                resp.into_body(),
                                MAX_ERROR_BODY_BYTES,
                                deadline,
                            )
                            .await?;
                            let err_bytes = maybe_decompress_bytes(
                                gzip_encoded,
                                err_bytes,
                                MAX_ERROR_BODY_BYTES,
                            )?;
                            let err_text = String::from_utf8_lossy(&err_bytes);
                            let err = Error::Server(
                                parse_server_error(status.as_u16(), &err_text, in_transaction)
                                    .with_retry_after(retry_after),
                            );
                            if is_cooldown_eligible_error(&err, false) {
                                self.health.record_failure(idx, retry_after);
                            }
                            let can_failover = can_failover_session
                                && !body_consumed.load(Ordering::Acquire)
                                && err.is_cluster_failover();
                            last_err = Some(err);
                            if can_failover {
                                continue;
                            }
                            break;
                        }

                        // Drain response body and propagate any mid-stream error.
                        let _ = read_limited_body_with_deadline(
                            resp.into_body(),
                            MAX_ERROR_BODY_BYTES,
                            deadline,
                        )
                        .await?;
                        self.health.record_success(idx);
                        self.active_endpoint.store(idx, Ordering::Relaxed);
                        return Ok(TransportInsertResponse {
                            status: status.as_u16(),
                            endpoint: ep.base_url(),
                            in_transaction,
                            query_id: resolved_query_id,
                        });
                    }
                    Err(err) => {
                        if is_cooldown_eligible_error(&err, false) {
                            self.health.record_failure(idx, None);
                        }
                        let can_failover = can_failover_session
                            && !body_consumed.load(Ordering::Acquire)
                            && err.is_pre_connect();
                        last_err = Some(err);
                        if !can_failover {
                            break;
                        }
                    }
                }
            }

            Err(last_err.unwrap_or_else(|| Error::Connection {
                message: "no endpoints configured".to_string(),
                dial_failed: true,
                timed_out: false,
                source: None,
            }))
        })
    }

    fn close_session(
        &self,
        session_id: String,
        headers: BTreeMap<String, String>,
        timeout: Option<Duration>,
    ) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            let idx = self.pins.get_and_touch(&session_id).unwrap_or_else(|| {
                self.active_endpoint.load(Ordering::Relaxed) % self.endpoints.len()
            });

            let ep = &self.endpoints[idx];
            // Contract §1.2: NEVER emit query settings on `session_close=1`.
            let query_pairs = vec![
                ("session_id".to_string(), session_id.clone()),
                ("session_close".to_string(), "1".to_string()),
            ];
            let uri = build_uri(ep, &query_pairs);
            let http_req = self.build_request(
                Method::POST,
                &uri,
                &headers,
                None,
                true,
                false,
                None,
                empty_body(),
            )?;
            let deadline = make_deadline(timeout.or(Some(self.ping_timeout)));
            let resp = self.send_with_deadline(http_req, deadline).await?;
            let status = resp.status();
            check_not_redirect(status)?;
            let retry_after = parse_retry_after_header(resp.headers());
            let body =
                read_limited_body_with_deadline(resp.into_body(), MAX_ERROR_BODY_BYTES, deadline)
                    .await?;
            if status.is_success() {
                self.health.record_success(idx);
                self.pins.forget(&session_id);
                return Ok(());
            }
            let body_str = String::from_utf8_lossy(&body);
            let err = Error::Server(
                parse_server_error(status.as_u16(), &body_str, None).with_retry_after(retry_after),
            );
            if !err.is_code(crate::error::ErrorCode::INVALID_TRANSACTION_STATE) {
                self.pins.forget(&session_id);
            }
            Err(err)
        })
    }

    fn close(&self) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            self.pins.clear();
            self.health.clear();
            Ok(())
        })
    }
}

fn is_cooldown_eligible_error(err: &Error, is_read_only: bool) -> bool {
    match err {
        Error::Connection {
            dial_failed: true, ..
        } => true,
        Error::Server(s) => {
            s.is_cluster_failover() || (is_read_only && matches!(s.http_status, 502 | 503))
        }
        _ => false,
    }
}

fn should_failover_error(err: &Error, is_read_only: bool) -> bool {
    match err {
        // Pre-connect dial/DNS failure is ALWAYS safe to fail over.
        Error::Connection {
            dial_failed: true, ..
        } => true,
        // Post-connect I/O failure or timeout is ONLY safe to fail over on read-only operations.
        Error::Connection {
            dial_failed: false, ..
        }
        | Error::Timeout(_) => is_read_only,
        Error::Server(s) => {
            if s.is_cluster_failover() {
                return true;
            }
            is_read_only && matches!(s.http_status, 502 | 503)
        }
        _ => false,
    }
}

fn error_chain_is_timeout(err: &(dyn std::error::Error + 'static)) -> bool {
    let mut cur: Option<&(dyn std::error::Error + 'static)> = Some(err);
    while let Some(e) = cur {
        if let Some(io_err) = e.downcast_ref::<std::io::Error>() {
            if io_err.kind() == std::io::ErrorKind::TimedOut {
                return true;
            }
        }
        cur = e.source();
    }
    false
}

fn check_not_redirect(status: StatusCode) -> Result<()> {
    if status.is_redirection() {
        return Err(Error::Protocol(format!(
            "unexpected HTTP redirect {} (automatic redirects are disabled by CoordinatorDB Client Contract)",
            status.as_u16()
        )));
    }
    Ok(())
}

fn parse_in_transaction_header(headers: &http::HeaderMap) -> Option<bool> {
    let val = headers
        .get("x-coordinatordb-in-transaction")?
        .to_str()
        .ok()?
        .trim();
    match val {
        "1" | "true" | "TRUE" => Some(true),
        "0" | "false" | "FALSE" => Some(false),
        _ => None,
    }
}

fn parse_query_id_header(headers: &http::HeaderMap) -> Option<String> {
    let val = headers
        .get("x-coordinatordb-query-id")?
        .to_str()
        .ok()?
        .trim();
    if val.is_empty() {
        None
    } else {
        Some(val.to_string())
    }
}

fn parse_retry_after_header(headers: &http::HeaderMap) -> Option<Duration> {
    let val = headers.get(RETRY_AFTER)?.to_str().ok()?;
    parse_retry_after(val, SystemTime::now())
}

fn is_gzip_encoded(headers: &http::HeaderMap) -> bool {
    headers.get_all(CONTENT_ENCODING).iter().any(|val| {
        val.to_str().ok().is_some_and(|s| {
            s.split(',').any(|tok| {
                let t = tok.trim();
                t.eq_ignore_ascii_case("gzip") || t.eq_ignore_ascii_case("x-gzip")
            })
        })
    })
}

#[cfg(feature = "gzip")]
fn maybe_decompress_bytes(gzip_encoded: bool, raw: Vec<u8>, limit: usize) -> Result<Vec<u8>> {
    use std::io::Read as _;
    if !gzip_encoded || raw.is_empty() {
        return Ok(raw);
    }
    let mut decoder = flate2::read::MultiGzDecoder::new(raw.as_slice()).take(limit as u64);
    let mut out = Vec::new();
    decoder
        .read_to_end(&mut out)
        .map_err(|e| Error::Protocol(format!("failed decompressing gzip response body: {e}")))?;
    Ok(out)
}

#[cfg(not(feature = "gzip"))]
fn maybe_decompress_bytes(gzip_encoded: bool, raw: Vec<u8>, _limit: usize) -> Result<Vec<u8>> {
    if gzip_encoded {
        return Err(Error::InvalidConfig(
            "received Content-Encoding: gzip response, but the `gzip` Cargo feature is disabled"
                .to_string(),
        ));
    }
    Ok(raw)
}

#[cfg(feature = "gzip")]
fn maybe_decompress_stream(gzip_encoded: bool, stream: ByteStream) -> Result<ByteStream> {
    use std::io::Write as _;

    if !gzip_encoded {
        return Ok(stream);
    }

    const INPUT_SLICE_BYTES: usize = 4096;

    struct GzipByteStream {
        inner: ByteStream,
        decoder: Option<flate2::write::MultiGzDecoder<Vec<u8>>>,
        pending_in: Bytes,
        saw_any_bytes: bool,
        done: bool,
    }

    impl Stream for GzipByteStream {
        type Item = Result<Bytes>;

        fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            loop {
                if self.done {
                    return Poll::Ready(None);
                }

                // Drain any pending compressed bytes incrementally in bounded slices.
                while !self.pending_in.is_empty() {
                    let take = self.pending_in.len().min(INPUT_SLICE_BYTES);
                    let slice = self.pending_in.split_to(take);
                    let Some(dec) = self.decoder.as_mut() else {
                        self.done = true;
                        return Poll::Ready(None);
                    };
                    if let Err(e) = dec.write_all(&slice) {
                        self.done = true;
                        self.decoder = None;
                        return Poll::Ready(Some(Err(Error::Protocol(format!(
                            "gzip decompression error: {e}"
                        )))));
                    }
                    if !dec.get_ref().is_empty() {
                        let out = std::mem::take(dec.get_mut());
                        return Poll::Ready(Some(Ok(Bytes::from(out))));
                    }
                }

                match self.inner.as_mut().poll_next(cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(Some(Ok(chunk))) => {
                        if !chunk.is_empty() {
                            self.saw_any_bytes = true;
                            self.pending_in = chunk;
                        }
                    }
                    Poll::Ready(Some(Err(err))) => {
                        self.done = true;
                        self.decoder = None;
                        return Poll::Ready(Some(Err(err)));
                    }
                    Poll::Ready(None) => {
                        self.done = true;
                        let Some(dec) = self.decoder.take() else {
                            return Poll::Ready(None);
                        };
                        if !self.saw_any_bytes {
                            return Poll::Ready(None);
                        }
                        match dec.finish() {
                            Ok(out) if !out.is_empty() => {
                                return Poll::Ready(Some(Ok(Bytes::from(out))));
                            }
                            Ok(_) => return Poll::Ready(None),
                            Err(e) => {
                                return Poll::Ready(Some(Err(Error::Protocol(format!(
                                    "gzip stream trailer/decompression error: {e}"
                                )))));
                            }
                        }
                    }
                }
            }
        }
    }

    Ok(Box::pin(GzipByteStream {
        inner: stream,
        decoder: Some(flate2::write::MultiGzDecoder::new(Vec::new())),
        pending_in: Bytes::new(),
        saw_any_bytes: false,
        done: false,
    }))
}

#[cfg(not(feature = "gzip"))]
fn maybe_decompress_stream(gzip_encoded: bool, stream: ByteStream) -> Result<ByteStream> {
    if gzip_encoded {
        return Err(Error::InvalidConfig(
            "received Content-Encoding: gzip response, but the `gzip` Cargo feature is disabled"
                .to_string(),
        ));
    }
    Ok(stream)
}

fn build_uri(ep: &Endpoint, query_pairs: &[(String, String)]) -> String {
    let mut uri = format!("{}/", ep.base_url());
    if !query_pairs.is_empty() {
        uri.push('?');
        let mut ser = url::form_urlencoded::Serializer::new(String::new());
        for (k, v) in query_pairs {
            ser.append_pair(k, v);
        }
        uri.push_str(&ser.finish());
    }
    uri
}

fn empty_body() -> BoxBody {
    Full::new(Bytes::new())
        .map_err(|never| match never {})
        .boxed_unsync()
}

fn full_body(bytes: Bytes) -> BoxBody {
    Full::new(bytes)
        .map_err(|never| match never {})
        .boxed_unsync()
}

fn shared_stream_to_box_body(stream: Arc<Mutex<ByteStream>>, consumed: Arc<AtomicBool>) -> BoxBody {
    struct SharedMapFrameStream {
        stream: Arc<Mutex<ByteStream>>,
        consumed: Arc<AtomicBool>,
    }
    impl Stream for SharedMapFrameStream {
        type Item = std::result::Result<Frame<Bytes>, std::io::Error>;
        fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            let mut guard = self.stream.lock().unwrap_or_else(|e| e.into_inner());
            match guard.as_mut().poll_next(cx) {
                Poll::Pending => Poll::Pending,
                Poll::Ready(None) => {
                    self.consumed.store(true, Ordering::Release);
                    Poll::Ready(None)
                }
                Poll::Ready(Some(Ok(b))) => {
                    self.consumed.store(true, Ordering::Release);
                    Poll::Ready(Some(Ok(Frame::data(b))))
                }
                Poll::Ready(Some(Err(e))) => {
                    self.consumed.store(true, Ordering::Release);
                    Poll::Ready(Some(Err(std::io::Error::other(e.to_string()))))
                }
            }
        }
    }
    StreamBody::new(SharedMapFrameStream { stream, consumed }).boxed_unsync()
}

fn incoming_to_byte_stream(incoming: Incoming, deadline: Option<Instant>) -> ByteStream {
    struct IncomingStream {
        incoming: Incoming,
        sleep: Option<Pin<Box<tokio::time::Sleep>>>,
    }
    impl Stream for IncomingStream {
        type Item = Result<Bytes>;
        fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            if let Some(sleep) = self.sleep.as_mut() {
                if std::future::Future::poll(sleep.as_mut(), cx).is_ready() {
                    return Poll::Ready(Some(Err(Error::Timeout(
                        "response stream exceeded query timeout".to_string(),
                    ))));
                }
            }
            loop {
                match Pin::new(&mut self.incoming).poll_frame(cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(None) => return Poll::Ready(None),
                    Poll::Ready(Some(Ok(frame))) => {
                        if let Ok(data) = frame.into_data() {
                            if !data.is_empty() {
                                return Poll::Ready(Some(Ok(data)));
                            }
                        }
                    }
                    Poll::Ready(Some(Err(err))) => {
                        return Poll::Ready(Some(Err(Error::Connection {
                            message: format!("mid-stream HTTP read error: {err}"),
                            dial_failed: false,
                            timed_out: error_chain_is_timeout(&err),
                            source: Some(Box::new(err)),
                        })));
                    }
                }
            }
        }
    }
    let sleep =
        deadline.map(|dl| Box::pin(tokio::time::sleep_until(tokio::time::Instant::from_std(dl))));
    Box::pin(IncomingStream { incoming, sleep })
}

fn make_deadline(timeout: Option<Duration>) -> Option<Instant> {
    timeout.filter(|d| !d.is_zero()).map(|d| Instant::now() + d)
}

async fn run_with_deadline<F, T>(deadline: Option<Instant>, fut: F) -> Result<T>
where
    F: std::future::Future<Output = T>,
{
    let Some(dl) = deadline else {
        return Ok(fut.await);
    };
    let Some(remaining) = dl.checked_duration_since(Instant::now()) else {
        return Err(Error::Timeout("request deadline exceeded".to_string()));
    };
    tokio::time::timeout(remaining, fut)
        .await
        .map_err(|_| Error::Timeout("request deadline exceeded".to_string()))
}

async fn read_limited_body_with_deadline(
    incoming: Incoming,
    limit: usize,
    deadline: Option<Instant>,
) -> Result<Vec<u8>> {
    run_with_deadline(deadline, read_limited_body(incoming, limit)).await?
}

async fn read_limited_body(mut incoming: Incoming, limit: usize) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    while let Some(frame_res) = incoming.frame().await {
        let frame = frame_res.map_err(|err| Error::Connection {
            message: format!("HTTP body read error: {err}"),
            dial_failed: false,
            timed_out: error_chain_is_timeout(&err),
            source: Some(Box::new(err)),
        })?;
        if let Ok(data) = frame.into_data() {
            if out.len() < limit {
                let take = (limit - out.len()).min(data.len());
                out.extend_from_slice(&data[..take]);
            }
        }
    }
    Ok(out)
}

fn build_rustls_config(tls: &TlsConfig) -> Result<ClientConfig> {
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    // Contract §1.3: explicitly enforce minimum TLS 1.2 (TLS 1.2 + TLS 1.3 only).
    let versions = &[&rustls::version::TLS13, &rustls::version::TLS12];

    let builder = ClientConfig::builder_with_provider(provider.clone())
        .with_protocol_versions(versions)
        .map_err(|e| Error::InvalidConfig(format!("failed configuring TLS 1.2+: {e}")))?;

    let mut roots = RootCertStore::empty();
    if let Some(ca_bytes) =
        load_optional_pem(tls.ca_pem.as_deref(), tls.ca_path.as_deref(), "ssl_ca")?
    {
        let mut reader = BufReader::new(ca_bytes.as_slice());
        let certs: Vec<CertificateDer<'static>> = rustls_pemfile::certs(&mut reader)
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|e| Error::InvalidConfig(format!("invalid PEM CA certificate: {e}")))?;
        if certs.is_empty() {
            return Err(Error::InvalidConfig(
                "ssl_ca contained no valid PEM certificates".to_string(),
            ));
        }
        let (added, _) = roots.add_parsable_certificates(certs);
        if added == 0 {
            return Err(Error::InvalidConfig(
                "ssl_ca contained no usable CA certificates".to_string(),
            ));
        }
    } else if tls.verify {
        let native = rustls_native_certs::load_native_certs();
        for cert in native.certs {
            let _ = roots.add(cert);
        }
    }

    let client_auth_pair = match (
        load_optional_pem(
            tls.cert_pem.as_deref(),
            tls.cert_path.as_deref(),
            "ssl_cert",
        )?,
        load_optional_pem(tls.key_pem.as_deref(), tls.key_path.as_deref(), "ssl_key")?,
    ) {
        (Some(cert_bytes), Some(key_bytes)) => {
            let mut cert_reader = BufReader::new(cert_bytes.as_slice());
            let certs: Vec<CertificateDer<'static>> = rustls_pemfile::certs(&mut cert_reader)
                .collect::<std::result::Result<Vec<_>, _>>()
                .map_err(|e| Error::InvalidConfig(format!("invalid ssl_cert PEM: {e}")))?;
            if certs.is_empty() {
                return Err(Error::InvalidConfig(
                    "ssl_cert contained no certificates".into(),
                ));
            }
            let mut key_reader = BufReader::new(key_bytes.as_slice());
            let key: PrivateKeyDer<'static> = rustls_pemfile::private_key(&mut key_reader)
                .map_err(|e| Error::InvalidConfig(format!("invalid ssl_key PEM: {e}")))?
                .ok_or_else(|| Error::InvalidConfig("ssl_key contained no private key".into()))?;
            Some((certs, key))
        }
        (None, None) => None,
        _ => {
            return Err(Error::InvalidConfig(
                "ssl_cert and ssl_key must both be provided for mTLS".into(),
            ));
        }
    };

    let cfg = if !tls.verify {
        let verifier = Arc::new(NoCertificateVerification(provider));
        let b = builder
            .dangerous()
            .with_custom_certificate_verifier(verifier);
        match client_auth_pair {
            Some((certs, key)) => b
                .with_client_auth_cert(certs, key)
                .map_err(|e| Error::InvalidConfig(format!("invalid mTLS client cert/key: {e}")))?,
            None => b.with_no_client_auth(),
        }
    } else {
        let b = builder.with_root_certificates(roots);
        match client_auth_pair {
            Some((certs, key)) => b
                .with_client_auth_cert(certs, key)
                .map_err(|e| Error::InvalidConfig(format!("invalid mTLS client cert/key: {e}")))?,
            None => b.with_no_client_auth(),
        }
    };

    Ok(cfg)
}

fn load_optional_pem(
    raw: Option<&[u8]>,
    path: Option<&std::path::Path>,
    label: &str,
) -> Result<Option<Vec<u8>>> {
    if let Some(bytes) = raw {
        return Ok(Some(bytes.to_vec()));
    }
    if let Some(p) = path {
        let data = fs::read(p)
            .map_err(|e| Error::InvalidConfig(format!("failed reading {label} {:?}: {e}", p)))?;
        return Ok(Some(data));
    }
    Ok(None)
}

/// Dev-only certificate verifier when `ssl_verify=false` is explicitly requested.
#[derive(Debug)]
struct NoCertificateVerification(Arc<rustls::crypto::CryptoProvider>);

impl ServerCertVerifier for NoCertificateVerification {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> std::result::Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}
