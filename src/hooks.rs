//! Lifecycle observability hooks (`CLIENT_CONTRACT.md` §9.6).
//!
//! Hooks can be attached on [`crate::Options::hooks`] or immutably via [`crate::Client::with_hook`].
//! Multiple hooks execute in registration order, sensitive headers such as `Authorization` are
//! automatically redacted in [`BeforeRequestEvent::headers`], and panicking callbacks are isolated
//! so connection cleanup, session closing, and transaction rollbacks are never broken.

use std::collections::BTreeMap;
use std::fmt;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::error::{Error, Result};
use crate::transport::{
    BoxFuture, InsertRequest, PingResult, Transport, TransportInsertResponse, TransportRequest,
    TransportResponse,
};

/// Callback invoked immediately before dispatching an HTTP request.
pub type BeforeRequestHook = Arc<dyn Fn(&BeforeRequestEvent) + Send + Sync>;
/// Callback invoked when a successful HTTP response completes.
pub type AfterResponseHook = Arc<dyn Fn(&AfterResponseEvent) + Send + Sync>;
/// Callback invoked when a request fails with a transport or server error.
pub type ErrorHook = Arc<dyn Fn(&ErrorEvent<'_>) + Send + Sync>;

/// Event payload passed to [`Hooks::on_before_request`].
#[derive(Debug, Clone)]
pub struct BeforeRequestEvent {
    /// HTTP method (`"GET"` or `"POST"`).
    pub method: String,
    /// Target endpoint base URL (e.g. `"http://127.0.0.1:24702"`).
    pub endpoint: String,
    /// Request path (`"/"` or `"/ping"`).
    pub path: String,
    /// Target database name (empty for `/ping` or `session_close=1`).
    pub database: String,
    /// SQL statement or insert query header (empty for `/ping` or `session_close=1`).
    pub sql: String,
    /// Whether the request is sent in read-only mode (`GET`).
    pub read_only: bool,
    /// Active stateful session ID, if any.
    pub session_id: Option<String>,
    /// Query correlation ID (`X-CoordinatorDB-Query-Id`), if set.
    pub query_id: Option<String>,
    /// Request headers with sensitive values (e.g. `Authorization`) redacted.
    pub headers: BTreeMap<String, String>,
}

/// Event payload passed to [`Hooks::on_after_response`].
#[derive(Debug, Clone)]
pub struct AfterResponseEvent {
    /// HTTP method (`"GET"` or `"POST"`).
    pub method: String,
    /// Responding endpoint base URL (reflects failover node if failover occurred).
    pub endpoint: String,
    /// Request path (`"/"` or `"/ping"`).
    pub path: String,
    /// Target database name.
    pub database: String,
    /// SQL statement or insert query header.
    pub sql: String,
    /// Whether the request was sent in read-only mode (`GET`).
    pub read_only: bool,
    /// Active stateful session ID, if any.
    pub session_id: Option<String>,
    /// Resolved query correlation ID (server-echoed `X-CoordinatorDB-Query-Id` or sent `query_id`).
    pub query_id: Option<String>,
    /// HTTP status code returned by the server (e.g. `200`).
    pub http_status: u16,
    /// Elapsed duration of the request.
    pub duration: Duration,
    /// Parsed `X-CoordinatorDB-In-Transaction` header when present.
    pub in_transaction: Option<bool>,
}

/// Event payload passed to [`Hooks::on_error`].
#[derive(Debug, Clone)]
pub struct ErrorEvent<'a> {
    /// HTTP method (`"GET"` or `"POST"`).
    pub method: String,
    /// Target endpoint base URL.
    pub endpoint: String,
    /// Request path (`"/"` or `"/ping"`).
    pub path: String,
    /// Target database name.
    pub database: String,
    /// SQL statement or insert query header.
    pub sql: String,
    /// Whether the request was sent in read-only mode (`GET`).
    pub read_only: bool,
    /// Active stateful session ID, if any.
    pub session_id: Option<String>,
    /// Query correlation ID (`X-CoordinatorDB-Query-Id`), if set.
    pub query_id: Option<String>,
    /// HTTP status code if the error was returned by the server.
    pub http_status: Option<u16>,
    /// Elapsed duration until the error occurred.
    pub duration: Duration,
    /// The transport or server error.
    pub error: &'a Error,
}

/// Lifecycle observability hooks attached to a [`crate::Client`] via [`crate::Options::hooks`]
/// or [`crate::Client::with_hook`].
///
/// Sensitive headers (`Authorization`, `Proxy-Authorization`) are automatically redacted in
/// [`BeforeRequestEvent::headers`], and panics inside callbacks are isolated so session and
/// transaction cleanup never breaks.
///
/// # Examples
///
/// ```no_run
/// use coordinatordb::{Client, Hooks};
///
/// # fn example() -> coordinatordb::Result<()> {
/// let db = Client::connect("coordinatordb://127.0.0.1:24702/default")?.with_hook(
///     Hooks::new()
///         .on_before_request(|ev| {
///             println!("-> {} {} qid={:?}", ev.method, ev.endpoint, ev.query_id);
///         })
///         .on_after_response(|ev| {
///             println!("<- {} ({:?})", ev.http_status, ev.duration);
///         })
///         .on_error(|ev| {
///             eprintln!("!! {} failed: {}", ev.endpoint, ev.error);
///         }),
/// );
/// # let _ = db;
/// # Ok(())
/// # }
/// ```
#[derive(Clone, Default)]
pub struct Hooks {
    /// Invoked immediately before dispatching an HTTP request.
    pub on_before_request: Option<BeforeRequestHook>,
    /// Invoked when a successful HTTP response is received.
    pub on_after_response: Option<AfterResponseHook>,
    /// Invoked when a request fails with a transport or server error.
    pub on_error: Option<ErrorHook>,
}

impl fmt::Debug for Hooks {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Hooks")
            .field("on_before_request", &self.on_before_request.is_some())
            .field("on_after_response", &self.on_after_response.is_some())
            .field("on_error", &self.on_error.is_some())
            .finish()
    }
}

impl Hooks {
    /// Creates an empty [`Hooks`] set.
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers an `on_before_request` callback.
    pub fn on_before_request<F>(mut self, f: F) -> Self
    where
        F: Fn(&BeforeRequestEvent) + Send + Sync + 'static,
    {
        self.on_before_request = Some(Arc::new(f));
        self
    }

    /// Registers an `on_after_response` callback.
    pub fn on_after_response<F>(mut self, f: F) -> Self
    where
        F: Fn(&AfterResponseEvent) + Send + Sync + 'static,
    {
        self.on_after_response = Some(Arc::new(f));
        self
    }

    /// Registers an `on_error` callback.
    pub fn on_error<F>(mut self, f: F) -> Self
    where
        F: Fn(&ErrorEvent<'_>) + Send + Sync + 'static,
    {
        self.on_error = Some(Arc::new(f));
        self
    }
}

/// Redacts sensitive headers (such as `Authorization` and `Proxy-Authorization`)
/// before passing them to observability hooks.
pub(crate) fn redact_headers(headers: &BTreeMap<String, String>) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    for (k, v) in headers {
        if k.eq_ignore_ascii_case("authorization") || k.eq_ignore_ascii_case("proxy-authorization")
        {
            out.insert(k.clone(), "[REDACTED]".to_string());
        } else {
            out.insert(k.clone(), v.clone());
        }
    }
    out
}

pub(crate) fn run_before_hooks(hooks: &[Hooks], event: &BeforeRequestEvent) {
    for h in hooks {
        if let Some(cb) = &h.on_before_request {
            let _ = catch_unwind(AssertUnwindSafe(|| cb(event)));
        }
    }
}

pub(crate) fn run_after_hooks(hooks: &[Hooks], event: &AfterResponseEvent) {
    for h in hooks {
        if let Some(cb) = &h.on_after_response {
            let _ = catch_unwind(AssertUnwindSafe(|| cb(event)));
        }
    }
}

pub(crate) fn run_error_hooks(hooks: &[Hooks], event: &ErrorEvent<'_>) {
    for h in hooks {
        if let Some(cb) = &h.on_error {
            let _ = catch_unwind(AssertUnwindSafe(|| cb(event)));
        }
    }
}

/// Internal lightweight [`Transport`] wrapper that runs registered [`Hooks`] around every
/// underlying transport call while sharing the exact same underlying connection pool.
#[derive(Debug)]
pub(crate) struct HookedTransport {
    inner: Arc<dyn Transport>,
    hooks: Arc<[Hooks]>,
    default_endpoint: String,
    ping_path: String,
    sql_path: String,
}

impl HookedTransport {
    pub(crate) fn wrap(
        inner: Arc<dyn Transport>,
        hooks: Arc<[Hooks]>,
        default_endpoint: String,
        path_prefix: &str,
        has_auth: bool,
    ) -> Arc<dyn Transport> {
        if hooks.is_empty() {
            return inner;
        }
        let sql_path = format!("{path_prefix}/");
        let ping_path = if has_auth {
            sql_path.clone()
        } else {
            format!("{path_prefix}/ping")
        };
        Arc::new(Self {
            inner,
            hooks,
            default_endpoint,
            ping_path,
            sql_path,
        })
    }
}

impl Transport for HookedTransport {
    fn ping(&self, timeout: Option<Duration>) -> BoxFuture<'_, Result<PingResult>> {
        Box::pin(async move {
            let start = Instant::now();
            let before = BeforeRequestEvent {
                method: "GET".to_string(),
                endpoint: self.default_endpoint.clone(),
                path: self.ping_path.clone(),
                database: String::new(),
                sql: String::new(),
                read_only: true,
                session_id: None,
                query_id: None,
                headers: BTreeMap::new(),
            };
            run_before_hooks(&self.hooks, &before);
            match self.inner.ping(timeout).await {
                Ok(res) => {
                    let after = AfterResponseEvent {
                        method: before.method,
                        endpoint: res.endpoint.clone(),
                        path: before.path,
                        database: before.database,
                        sql: before.sql,
                        read_only: true,
                        session_id: None,
                        query_id: None,
                        http_status: 200,
                        duration: start.elapsed(),
                        in_transaction: None,
                    };
                    run_after_hooks(&self.hooks, &after);
                    Ok(res)
                }
                Err(err) => {
                    let ev = ErrorEvent {
                        method: before.method,
                        endpoint: before.endpoint,
                        path: before.path,
                        database: before.database,
                        sql: before.sql,
                        read_only: true,
                        session_id: None,
                        query_id: None,
                        http_status: err.as_server().map(|s| s.http_status),
                        duration: start.elapsed(),
                        error: &err,
                    };
                    run_error_hooks(&self.hooks, &ev);
                    Err(err)
                }
            }
        })
    }

    fn execute(&self, req: TransportRequest) -> BoxFuture<'_, Result<TransportResponse>> {
        Box::pin(async move {
            let start = Instant::now();
            let method = if req.read_only { "GET" } else { "POST" }.to_string();
            let session_id = req.session.as_ref().map(|s| s.session_id.clone());
            let query_id = req.query_id.clone();
            let before = BeforeRequestEvent {
                method,
                endpoint: self.default_endpoint.clone(),
                path: self.sql_path.clone(),
                database: req.database.clone(),
                sql: req.sql.clone(),
                read_only: req.read_only,
                session_id,
                query_id,
                headers: redact_headers(&req.headers),
            };
            run_before_hooks(&self.hooks, &before);
            match self.inner.execute(req).await {
                Ok(resp) => {
                    let after = AfterResponseEvent {
                        method: before.method,
                        endpoint: if resp.endpoint.is_empty() {
                            before.endpoint
                        } else {
                            resp.endpoint.clone()
                        },
                        path: before.path,
                        database: before.database,
                        sql: before.sql,
                        read_only: before.read_only,
                        session_id: before.session_id,
                        query_id: resp.query_id.clone().or(before.query_id),
                        http_status: resp.status,
                        duration: start.elapsed(),
                        in_transaction: resp.in_transaction,
                    };
                    run_after_hooks(&self.hooks, &after);
                    Ok(resp)
                }
                Err(err) => {
                    let ev = ErrorEvent {
                        method: before.method,
                        endpoint: before.endpoint,
                        path: before.path,
                        database: before.database,
                        sql: before.sql,
                        read_only: before.read_only,
                        session_id: before.session_id,
                        query_id: before.query_id,
                        http_status: err.as_server().map(|s| s.http_status),
                        duration: start.elapsed(),
                        error: &err,
                    };
                    run_error_hooks(&self.hooks, &ev);
                    Err(err)
                }
            }
        })
    }

    fn insert(&self, req: InsertRequest) -> BoxFuture<'_, Result<TransportInsertResponse>> {
        Box::pin(async move {
            let start = Instant::now();
            let session_id = req.session.as_ref().map(|s| s.session_id.clone());
            let query_id = req.query_id.clone();
            let before = BeforeRequestEvent {
                method: "POST".to_string(),
                endpoint: self.default_endpoint.clone(),
                path: self.sql_path.clone(),
                database: req.database.clone(),
                sql: req.query.clone(),
                read_only: false,
                session_id,
                query_id,
                headers: redact_headers(&req.headers),
            };
            run_before_hooks(&self.hooks, &before);
            match self.inner.insert(req).await {
                Ok(resp) => {
                    let after = AfterResponseEvent {
                        method: before.method,
                        endpoint: if resp.endpoint.is_empty() {
                            before.endpoint
                        } else {
                            resp.endpoint.clone()
                        },
                        path: before.path,
                        database: before.database,
                        sql: before.sql,
                        read_only: false,
                        session_id: before.session_id,
                        query_id: resp.query_id.clone().or(before.query_id),
                        http_status: resp.status,
                        duration: start.elapsed(),
                        in_transaction: resp.in_transaction,
                    };
                    run_after_hooks(&self.hooks, &after);
                    Ok(resp)
                }
                Err(err) => {
                    let ev = ErrorEvent {
                        method: before.method,
                        endpoint: before.endpoint,
                        path: before.path,
                        database: before.database,
                        sql: before.sql,
                        read_only: false,
                        session_id: before.session_id,
                        query_id: before.query_id,
                        http_status: err.as_server().map(|s| s.http_status),
                        duration: start.elapsed(),
                        error: &err,
                    };
                    run_error_hooks(&self.hooks, &ev);
                    Err(err)
                }
            }
        })
    }

    fn close_session(
        &self,
        session_id: String,
        headers: BTreeMap<String, String>,
        timeout: Option<Duration>,
    ) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            let start = Instant::now();
            let before = BeforeRequestEvent {
                method: "POST".to_string(),
                endpoint: self.default_endpoint.clone(),
                path: self.sql_path.clone(),
                database: String::new(),
                sql: String::new(),
                read_only: false,
                session_id: Some(session_id.clone()),
                query_id: None,
                headers: redact_headers(&headers),
            };
            run_before_hooks(&self.hooks, &before);
            match self.inner.close_session(session_id, headers, timeout).await {
                Ok(()) => {
                    let after = AfterResponseEvent {
                        method: before.method,
                        endpoint: before.endpoint,
                        path: before.path,
                        database: before.database,
                        sql: before.sql,
                        read_only: false,
                        session_id: before.session_id,
                        query_id: None,
                        http_status: 200,
                        duration: start.elapsed(),
                        in_transaction: None,
                    };
                    run_after_hooks(&self.hooks, &after);
                    Ok(())
                }
                Err(err) => {
                    let ev = ErrorEvent {
                        method: before.method,
                        endpoint: before.endpoint,
                        path: before.path,
                        database: before.database,
                        sql: before.sql,
                        read_only: false,
                        session_id: before.session_id,
                        query_id: None,
                        http_status: err.as_server().map(|s| s.http_status),
                        duration: start.elapsed(),
                        error: &err,
                    };
                    run_error_hooks(&self.hooks, &ev);
                    Err(err)
                }
            }
        })
    }

    fn close(&self) -> BoxFuture<'_, Result<()>> {
        self.inner.close()
    }
}
