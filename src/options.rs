//! Client configuration, canonical DSN parser, TLS/mTLS, retry, query, session, and transaction options.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use futures_core::Stream;
use tokio::io::AsyncReadExt;
use tokio::sync::mpsc;

use crate::error::{Error, Result};
use crate::format::Format;
use crate::hooks::Hooks;
use crate::tsv::ByteStream;
use crate::types::Value;
use crate::version::DEFAULT_USER_AGENT;

/// Default CoordinatorDB HTTP host.
pub const DEFAULT_HOST: &str = "127.0.0.1";
/// Default CoordinatorDB HTTP port.
pub const DEFAULT_PORT: u16 = 24702;
/// Default CoordinatorDB HTTPS port.
pub const DEFAULT_HTTPS_PORT: u16 = 443;
/// Default database name.
pub const DEFAULT_DATABASE: &str = "default";
/// Default connect timeout (`10s`).
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// Default idle session timeout (`60s`).
pub const DEFAULT_SESSION_TIMEOUT_SECS: u64 = 60;
/// Default endpoint cooldown duration for multi-endpoint failover (`5s`).
pub const DEFAULT_FAILOVER_COOLDOWN: Duration = Duration::from_secs(5);

/// Formatted CoordinatorDB per-query `SETTINGS` value (`CLIENT_CONTRACT.md` §1.2).
///
/// Booleans encode as `"1"` / `"0"` (matching CoordinatorDB `http.rs::parse_http_bool`),
/// integers and floats encode as base-10 strings, and strings pass through raw.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SettingValue(String);

impl SettingValue {
    /// Returns the formatted wire string value.
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Consumes `self` and returns the formatted wire `String`.
    pub fn into_string(self) -> String {
        self.0
    }
}

impl std::fmt::Display for SettingValue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl From<SettingValue> for String {
    fn from(v: SettingValue) -> Self {
        v.0
    }
}

impl From<bool> for SettingValue {
    fn from(v: bool) -> Self {
        Self(if v { "1" } else { "0" }.to_string())
    }
}
impl From<i8> for SettingValue {
    fn from(v: i8) -> Self {
        Self(v.to_string())
    }
}
impl From<i16> for SettingValue {
    fn from(v: i16) -> Self {
        Self(v.to_string())
    }
}
impl From<i32> for SettingValue {
    fn from(v: i32) -> Self {
        Self(v.to_string())
    }
}
impl From<i64> for SettingValue {
    fn from(v: i64) -> Self {
        Self(v.to_string())
    }
}
impl From<i128> for SettingValue {
    fn from(v: i128) -> Self {
        Self(v.to_string())
    }
}
impl From<isize> for SettingValue {
    fn from(v: isize) -> Self {
        Self(v.to_string())
    }
}
impl From<u8> for SettingValue {
    fn from(v: u8) -> Self {
        Self(v.to_string())
    }
}
impl From<u16> for SettingValue {
    fn from(v: u16) -> Self {
        Self(v.to_string())
    }
}
impl From<u32> for SettingValue {
    fn from(v: u32) -> Self {
        Self(v.to_string())
    }
}
impl From<u64> for SettingValue {
    fn from(v: u64) -> Self {
        Self(v.to_string())
    }
}
impl From<u128> for SettingValue {
    fn from(v: u128) -> Self {
        Self(v.to_string())
    }
}
impl From<usize> for SettingValue {
    fn from(v: usize) -> Self {
        Self(v.to_string())
    }
}
impl From<f32> for SettingValue {
    fn from(v: f32) -> Self {
        Self(v.to_string())
    }
}
impl From<f64> for SettingValue {
    fn from(v: f64) -> Self {
        Self(v.to_string())
    }
}
impl From<&str> for SettingValue {
    fn from(v: &str) -> Self {
        Self(v.to_string())
    }
}
impl From<String> for SettingValue {
    fn from(v: String) -> Self {
        Self(v)
    }
}
impl From<&String> for SettingValue {
    fn from(v: &String) -> Self {
        Self(v.clone())
    }
}

/// Validates a single CoordinatorDB per-query setting name (`CLIENT_CONTRACT.md` §1.2).
///
/// Rejects empty/whitespace names and reserved HTTP query parameter names
/// (`query`, `database`, `session_id`, `session_timeout`, `session_check`, `session_close`,
/// or anything starting with `param_`).
pub(crate) fn validate_setting_name(name: &str) -> Result<()> {
    if name.trim().is_empty() {
        return Err(Error::InvalidConfig(
            "query setting name cannot be empty".to_string(),
        ));
    }
    let lower = name.to_ascii_lowercase();
    if matches!(
        lower.as_str(),
        "query" | "database" | "session_id" | "session_timeout" | "session_check" | "session_close"
    ) || lower.starts_with("param_")
    {
        return Err(Error::InvalidConfig(format!(
            "query setting name {name:?} is reserved by CoordinatorDB HTTP protocol"
        )));
    }
    Ok(())
}

/// Validates every key in a per-query settings map.
pub(crate) fn validate_settings(settings: &BTreeMap<String, String>) -> Result<()> {
    for key in settings.keys() {
        validate_setting_name(key)?;
    }
    Ok(())
}

/// Merges per-request settings over base (client/session) settings and validates all keys.
pub(crate) fn merge_settings(
    base: &BTreeMap<String, String>,
    overlay: &BTreeMap<String, String>,
) -> Result<BTreeMap<String, String>> {
    let mut out = base.clone();
    for (k, v) in overlay {
        out.insert(k.clone(), v.clone());
    }
    validate_settings(&out)?;
    Ok(out)
}

/// Validates a query correlation ID for `X-CoordinatorDB-Query-Id` (`CLIENT_CONTRACT.md` §1.3).
pub(crate) fn validate_query_id(id: &str) -> Result<()> {
    if id.trim().is_empty() {
        return Err(Error::InvalidConfig("query_id cannot be empty".to_string()));
    }
    if id.bytes().any(|b| b == b'\r' || b == b'\n' || b == 0) {
        return Err(Error::InvalidConfig(
            "query_id cannot contain CR, LF, or NUL bytes".to_string(),
        ));
    }
    Ok(())
}

/// HTTP Basic authentication credentials.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct Auth {
    /// Basic Auth username.
    pub username: String,
    /// Basic Auth password.
    pub password: String,
}

impl std::fmt::Debug for Auth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Auth")
            .field("username", &self.username)
            .field(
                "password",
                &if self.password.is_empty() { "" } else { "***" },
            )
            .finish()
    }
}

impl Auth {
    /// Creates Basic Auth credentials.
    pub fn new(username: impl Into<String>, password: impl Into<String>) -> Self {
        Self {
            username: username.into(),
            password: password.into(),
        }
    }

    /// Returns `true` when username or password is set.
    pub fn is_configured(&self) -> bool {
        !self.username.is_empty() || !self.password.is_empty()
    }
}

/// TLS / mTLS client configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TlsConfig {
    /// Enable HTTPS transport (`ssl=true`).
    pub enabled: bool,
    /// Verify server certificates (`ssl_verify=true` by default).
    pub verify: bool,
    /// Optional path to a custom PEM CA bundle (`ssl_ca`).
    pub ca_path: Option<PathBuf>,
    /// Optional raw PEM CA bundle bytes (takes precedence over `ca_path`).
    pub ca_pem: Option<Vec<u8>>,
    /// Optional path to a client mTLS certificate PEM (`ssl_cert`, requires `key_path`/`key_pem`).
    pub cert_path: Option<PathBuf>,
    /// Optional raw client mTLS certificate PEM bytes.
    pub cert_pem: Option<Vec<u8>>,
    /// Optional path to a client mTLS private key PEM (`ssl_key`, requires `cert_path`/`cert_pem`).
    pub key_path: Option<PathBuf>,
    /// Optional raw client mTLS private key PEM bytes.
    pub key_pem: Option<Vec<u8>>,
}

impl Default for TlsConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            verify: true,
            ca_path: None,
            ca_pem: None,
            cert_path: None,
            cert_pem: None,
            key_path: None,
            key_pem: None,
        }
    }
}

impl TlsConfig {
    /// Returns `true` if any custom CA or client cert/key material is configured.
    pub fn has_custom_material(&self) -> bool {
        self.ca_path.is_some()
            || self.ca_pem.is_some()
            || self.cert_path.is_some()
            || self.cert_pem.is_some()
            || self.key_path.is_some()
            || self.key_pem.is_some()
    }

    /// Returns `true` when TLS should be enabled (explicit `enabled = true` or custom CA/cert material set).
    pub fn effective_enabled(&self) -> bool {
        self.enabled || self.has_custom_material()
    }
}

/// Opt-in automatic retry policy for safe/idempotent operations (`Ping` and stateless `ReadOnly` `GET`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetryPolicy {
    /// Maximum number of retries after the initial attempt (`0` disables retries).
    pub max_retries: u32,
    /// Initial backoff delay before the first retry (default `50ms`).
    pub base_delay: Duration,
    /// Upper bound on backoff delay (default `2s`).
    pub max_delay: Duration,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_retries: 0,
            base_delay: Duration::from_millis(50),
            max_delay: Duration::from_secs(2),
        }
    }
}

/// A resolved HTTP/HTTPS endpoint (`scheme://host:port{path_prefix}`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Endpoint {
    /// `"http"` or `"https"`.
    pub scheme: String,
    /// Unbracketed hostname or IP literal (e.g. `"127.0.0.1"`, `"::1"`).
    pub host: String,
    /// Port number (`1..=65535`).
    pub port: u16,
    /// Normalized reverse-proxy path prefix (`""` or `"/prefix"`, never trailing `/`).
    pub path_prefix: String,
}

impl Endpoint {
    /// Returns `host:port` (bracketing IPv6 literals, e.g. `[::1]:24702`).
    pub fn authority(&self) -> String {
        if self.host.contains(':') && !self.host.starts_with('[') {
            format!("[{}]:{}", self.host, self.port)
        } else {
            format!("{}:{}", self.host, self.port)
        }
    }

    /// Returns `scheme://authority{path_prefix}` with no trailing slash.
    pub fn base_url(&self) -> String {
        format!("{}://{}{}", self.scheme, self.authority(), self.path_prefix)
    }
}

/// Client connection and behavior options.
#[derive(Debug, Clone)]
pub struct Options {
    /// One or more endpoints (`host[:port]` or full URLs). When empty, defaults to `127.0.0.1:24702`.
    pub addrs: Vec<String>,
    /// Target database name (defaults to `"default"`).
    pub database: String,
    /// Optional HTTP Basic authentication credentials.
    pub auth: Auth,
    /// TLS / mTLS settings.
    pub tls: TlsConfig,
    /// TCP dial + TLS handshake timeout (defaults to `10s`).
    pub connect_timeout: Duration,
    /// Per-request read/exec timeout (`None` or `Duration::ZERO` = unlimited; `ping` falls back to `connect_timeout`).
    pub query_timeout: Option<Duration>,
    /// Default server-side idle timeout for stateful sessions in seconds (defaults to `60`).
    pub session_timeout_secs: u64,
    /// When `true`, send queries via HTTP `GET` and start transactions with `BEGIN READ ONLY`.
    pub read_only: bool,
    /// When `true`, decode `String`/`FixedString` columns as lossless raw `Value::Bytes` without
    /// needing a per-call [`RequestOptions`].
    pub raw_strings: bool,
    /// Reverse-proxy path prefix (normalized to `""` or `"/prefix"`).
    pub path_prefix: String,
    /// Custom `User-Agent` / client name (defaults to `coordinatordb-rs/<version>`).
    pub client_name: String,
    /// Extra static HTTP headers sent on every request.
    pub headers: BTreeMap<String, String>,
    /// Client-scoped per-query CoordinatorDB `SETTINGS` emitted as URL query params `&<name>=<val>`.
    pub settings: BTreeMap<String, String>,
    /// Opt-in HTTP response compression (`Accept-Encoding: gzip` + O(1) streaming decompression).
    pub compression: bool,
    /// Optional default query correlation ID sent as `X-CoordinatorDB-Query-Id`.
    pub query_id: Option<String>,
    /// Multi-endpoint health-aware cooldown duration (default `5s`; `Duration::ZERO` disables cooldown).
    pub failover_cooldown: Duration,
    /// Opt-in retry policy for safe read-only queries and `ping`.
    pub retry: RetryPolicy,
    /// Lifecycle observability hooks invoked in registration order.
    pub hooks: Vec<Hooks>,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            addrs: vec![format!("{DEFAULT_HOST}:{DEFAULT_PORT}")],
            database: DEFAULT_DATABASE.to_string(),
            auth: Auth::default(),
            tls: TlsConfig::default(),
            connect_timeout: DEFAULT_CONNECT_TIMEOUT,
            query_timeout: None,
            session_timeout_secs: DEFAULT_SESSION_TIMEOUT_SECS,
            read_only: false,
            raw_strings: false,
            path_prefix: String::new(),
            client_name: DEFAULT_USER_AGENT.to_string(),
            headers: BTreeMap::new(),
            settings: BTreeMap::new(),
            compression: false,
            query_id: None,
            failover_cooldown: DEFAULT_FAILOVER_COOLDOWN,
            retry: RetryPolicy::default(),
            hooks: Vec::new(),
        }
    }
}

impl Options {
    /// Creates options targeting a single `host:port` (or URL) address.
    pub fn new(addr: impl Into<String>) -> Self {
        Self {
            addrs: vec![addr.into()],
            ..Self::default()
        }
    }

    /// Validates options and resolves all configured [`Endpoint`]s.
    pub fn resolve_endpoints(&self) -> Result<Vec<Endpoint>> {
        if self.session_timeout_secs == 0 {
            return Err(Error::InvalidConfig(
                "session_timeout must be a positive integer number of seconds".to_string(),
            ));
        }
        let has_cert = self.tls.cert_path.is_some() || self.tls.cert_pem.is_some();
        let has_key = self.tls.key_path.is_some() || self.tls.key_pem.is_some();
        if has_cert != has_key {
            return Err(Error::InvalidConfig(
                "ssl_cert and ssl_key must be configured together for mTLS".to_string(),
            ));
        }

        let effective_tls = self.tls.effective_enabled();
        let norm_prefix = normalize_path_prefix(&self.path_prefix);
        let raw_addrs: Vec<String> = if self.addrs.is_empty() {
            let port = if effective_tls {
                DEFAULT_HTTPS_PORT
            } else {
                DEFAULT_PORT
            };
            vec![format!("{DEFAULT_HOST}:{port}")]
        } else {
            self.addrs.clone()
        };

        let mut endpoints = Vec::with_capacity(raw_addrs.len());
        for raw in raw_addrs {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                return Err(Error::InvalidConfig("empty endpoint address".to_string()));
            }
            let ep = parse_single_endpoint(trimmed, effective_tls, &norm_prefix)?;
            endpoints.push(ep);
        }
        Ok(endpoints)
    }

    /// Effective `User-Agent` header value.
    pub fn effective_user_agent(&self) -> &str {
        let trimmed = self.client_name.trim();
        if trimmed.is_empty() {
            DEFAULT_USER_AGENT
        } else {
            trimmed
        }
    }

    /// Effective timeout for `ping()` (falls back to `connect_timeout` when `query_timeout` is unset/zero).
    pub fn effective_ping_timeout(&self) -> Duration {
        match self.query_timeout {
            Some(d) if !d.is_zero() => d,
            _ if !self.connect_timeout.is_zero() => self.connect_timeout,
            _ => DEFAULT_CONNECT_TIMEOUT,
        }
    }
}

/// Supported transaction isolation levels in CoordinatorDB.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum IsolationLevel {
    /// Engine default (MVCC Snapshot Isolation / `REPEATABLE READ`).
    #[default]
    Default,
    /// `REPEATABLE READ` (MVCC Snapshot Isolation).
    RepeatableRead,
    /// `SNAPSHOT` (alias for MVCC Snapshot Isolation).
    Snapshot,
    /// `READ UNCOMMITTED` — explicitly rejected by CoordinatorDB client contract.
    ReadUncommitted,
    /// `READ COMMITTED` — explicitly rejected by CoordinatorDB client contract.
    ReadCommitted,
    /// `SERIALIZABLE` — explicitly rejected by CoordinatorDB client contract.
    Serializable,
}

impl IsolationLevel {
    /// Validates whether CoordinatorDB supports this isolation level.
    pub fn validate(self) -> Result<()> {
        match self {
            Self::Default | Self::RepeatableRead | Self::Snapshot => Ok(()),
            Self::ReadUncommitted => Err(Error::UnsupportedIsolation("READ UNCOMMITTED".into())),
            Self::ReadCommitted => Err(Error::UnsupportedIsolation("READ COMMITTED".into())),
            Self::Serializable => Err(Error::UnsupportedIsolation("SERIALIZABLE".into())),
        }
    }
}

/// Options for opening a stateful HTTP session.
#[derive(Debug, Clone, Default)]
pub struct SessionOptions {
    /// Override target database for the initial session request.
    pub database: Option<String>,
    /// Override server-side idle session timeout in seconds.
    pub timeout_secs: Option<u64>,
    /// Extra headers attached to every request in this session (including `session_close=1`).
    pub headers: BTreeMap<String, String>,
}

impl SessionOptions {
    /// Overrides the initial database for this session.
    pub fn with_database(mut self, db: impl Into<String>) -> Self {
        self.database = Some(db.into());
        self
    }

    /// Overrides the server-side idle session timeout in seconds.
    pub fn with_timeout_secs(mut self, secs: u64) -> Self {
        self.timeout_secs = Some(secs);
        self
    }

    /// Adds a header attached to every request in this session (including `session_close=1`).
    pub fn with_header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.insert(name.into(), value.into());
        self
    }

    /// Merges multiple headers into this session's header map.
    pub fn with_headers(
        mut self,
        headers: impl IntoIterator<Item = (impl Into<String>, impl Into<String>)>,
    ) -> Self {
        for (k, v) in headers {
            self.headers.insert(k.into(), v.into());
        }
        self
    }
}

/// Options for starting an interactive MVCC transaction (`begin_transaction` / `transaction`).
#[derive(Debug, Clone)]
pub struct TxOptions {
    /// Start transaction with `BEGIN READ ONLY`.
    pub read_only: bool,
    /// Requested isolation level (only `Default`, `RepeatableRead`, `Snapshot` are accepted).
    pub isolation: IsolationLevel,
    /// Override session idle timeout for an owned session.
    pub session_timeout_secs: Option<u64>,
    /// Callback-level retry count on `TRANSACTION_CONFLICT` (`1110`, HTTP `409`) inside `transaction(...)`.
    pub max_retries: u32,
    /// Base delay for conflict retry exponential backoff (default `25ms`).
    pub retry_base_delay: Duration,
    /// Max delay for conflict retry backoff (default `1s`).
    pub retry_max_delay: Duration,
    /// Extra headers for this transaction.
    pub headers: BTreeMap<String, String>,
}

impl Default for TxOptions {
    fn default() -> Self {
        Self {
            read_only: false,
            isolation: IsolationLevel::Default,
            session_timeout_secs: None,
            max_retries: 0,
            retry_base_delay: Duration::from_millis(25),
            retry_max_delay: Duration::from_secs(1),
            headers: BTreeMap::new(),
        }
    }
}

impl TxOptions {
    /// Toggles `BEGIN READ ONLY`.
    pub fn read_only(mut self, ro: bool) -> Self {
        self.read_only = ro;
        self
    }

    /// Sets the requested [`IsolationLevel`].
    pub fn with_isolation(mut self, isolation: IsolationLevel) -> Self {
        self.isolation = isolation;
        self
    }

    /// Sets callback-level retry count on `TRANSACTION_CONFLICT` (`1110`, HTTP `409`).
    pub fn with_max_retries(mut self, retries: u32) -> Self {
        self.max_retries = retries;
        self
    }

    /// Adds a header for this transaction.
    pub fn with_header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.insert(name.into(), value.into());
        self
    }
}

/// Per-request execution options ([`crate::Client::query_with`], [`crate::Client::exec_with`],
/// [`crate::Client::export_with`]).
///
/// Supports positional `?` arguments ([`RequestOptions::with_arg`]), server-side named
/// `{name:Type}` parameters ([`RequestOptions::with_param`]), per-query CoordinatorDB `SETTINGS`
/// ([`RequestOptions::with_setting`]), correlation IDs ([`RequestOptions::with_query_id`]), and
/// per-call timeout/header overrides.
///
/// # Examples
///
/// ```
/// use std::time::Duration;
/// use coordinatordb::RequestOptions;
///
/// let opts = RequestOptions::default()
///     .with_param("kind", "buy")
///     .with_setting("max_workers", 4)
///     .with_query_id("req-42")
///     .with_timeout(Duration::from_secs(10))
///     .read_only(true);
///
/// assert_eq!(opts.query_id.as_deref(), Some("req-42"));
/// assert_eq!(opts.settings.get("max_workers").map(String::as_str), Some("4"));
/// ```
#[derive(Debug, Clone, Default)]
pub struct RequestOptions {
    /// Override target database for stateless requests.
    pub database: Option<String>,
    /// Positional `?` arguments substituted client-side as safe CoordinatorDB SQL literals.
    pub args: Vec<Value>,
    /// Named SQL bind parameters sent as `param_<name>` HTTP query parameters.
    pub params: BTreeMap<String, Value>,
    /// Override read-only mode (`Some(true)` forces `GET`, `Some(false)` forces `POST`).
    pub read_only: Option<bool>,
    /// Override per-request timeout.
    pub timeout: Option<Duration>,
    /// Extra per-request HTTP headers.
    pub headers: BTreeMap<String, String>,
    /// Per-request CoordinatorDB `SETTINGS` merged over client-scoped settings (per-request wins).
    pub settings: BTreeMap<String, String>,
    /// Optional per-request query correlation ID (`X-CoordinatorDB-Query-Id`).
    pub query_id: Option<String>,
    /// Override lossless raw `Vec<u8>` decoding for `String`/`FixedString` columns (and inside composites).
    pub raw_strings: Option<bool>,
}

impl RequestOptions {
    /// Convenience builder adding a single positional `?` argument.
    pub fn with_arg(mut self, arg: impl Into<Value>) -> Self {
        self.args.push(arg.into());
        self
    }

    /// Convenience builder adding positional `?` arguments.
    pub fn with_args(mut self, args: impl IntoIterator<Item = Value>) -> Self {
        self.args.extend(args);
        self
    }

    /// Convenience builder adding a named `param_<name>` parameter.
    pub fn with_param(mut self, name: impl Into<String>, value: impl Into<Value>) -> Self {
        self.params.insert(name.into(), value.into());
        self
    }

    /// Convenience builder adding multiple named `param_<name>` parameters.
    pub fn with_params(
        mut self,
        params: impl IntoIterator<Item = (impl Into<String>, impl Into<Value>)>,
    ) -> Self {
        for (k, v) in params {
            self.params.insert(k.into(), v.into());
        }
        self
    }

    /// Convenience builder overriding the target database for stateless requests.
    pub fn with_database(mut self, db: impl Into<String>) -> Self {
        self.database = Some(db.into());
        self
    }

    /// Convenience builder overriding the per-request timeout.
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// Convenience builder adding a per-request HTTP header.
    pub fn with_header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.insert(name.into(), value.into());
        self
    }

    /// Convenience builder adding multiple per-request HTTP headers.
    pub fn with_headers(
        mut self,
        headers: impl IntoIterator<Item = (impl Into<String>, impl Into<String>)>,
    ) -> Self {
        for (k, v) in headers {
            self.headers.insert(k.into(), v.into());
        }
        self
    }

    /// Convenience builder enabling read-only HTTP `GET` mode.
    pub fn read_only(mut self, ro: bool) -> Self {
        self.read_only = Some(ro);
        self
    }

    /// Convenience builder setting raw lossless binary string mode.
    pub fn raw_strings(mut self, raw: bool) -> Self {
        self.raw_strings = Some(raw);
        self
    }

    /// Convenience builder adding a per-request CoordinatorDB `SETTINGS` key-value pair.
    pub fn with_setting(mut self, name: impl Into<String>, value: impl Into<SettingValue>) -> Self {
        self.settings
            .insert(name.into(), value.into().into_string());
        self
    }

    /// Convenience builder merging multiple per-request CoordinatorDB `SETTINGS` entries.
    pub fn with_settings<K, V>(mut self, settings: impl IntoIterator<Item = (K, V)>) -> Self
    where
        K: Into<String>,
        V: Into<SettingValue>,
    {
        for (k, v) in settings {
            self.settings.insert(k.into(), v.into().into_string());
        }
        self
    }

    /// Convenience builder setting a per-request query correlation ID (`X-CoordinatorDB-Query-Id`).
    pub fn with_query_id(mut self, id: impl Into<String>) -> Self {
        self.query_id = Some(id.into());
        self
    }
}

/// Payload accepted by [`crate::Client::insert`], [`crate::Client::insert_with`], and [`crate::Executor::insert`].
pub enum InsertData {
    /// Positional row slices/vectors streamed in O(1) memory (`Format::SqlValues` default or `Format::Tsv`).
    Rows(Vec<Vec<Value>>),
    /// Named/keyed rows (`column_name -> Value`) streamed in O(1) memory.
    NamedRows(Vec<BTreeMap<String, Value>>),
    /// Pre-formatted raw bytes (requires an input [`Format`] in [`InsertOptions`]).
    Bytes(Bytes),
    /// O(1)-memory streaming raw formatted bytes (requires an input [`Format`] in [`InsertOptions`]).
    Stream(ByteStream),
}

impl std::fmt::Debug for InsertData {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Rows(r) => f.debug_tuple("Rows").field(&r.len()).finish(),
            Self::NamedRows(r) => f.debug_tuple("NamedRows").field(&r.len()).finish(),
            Self::Bytes(b) => f.debug_tuple("Bytes").field(&b.len()).finish(),
            Self::Stream(_) => f.write_str("Stream(<ByteStream>)"),
        }
    }
}

impl InsertData {
    /// Builds row-based insert data from any nested iterable of [`Value`]s.
    pub fn rows<R, I>(rows: I) -> Self
    where
        I: IntoIterator<Item = R>,
        R: IntoIterator<Item = Value>,
    {
        Self::Rows(rows.into_iter().map(|r| r.into_iter().collect()).collect())
    }

    /// Builds named-row insert data from any iterable of `BTreeMap<String, Value>`.
    pub fn named_rows(rows: impl IntoIterator<Item = BTreeMap<String, Value>>) -> Self {
        Self::NamedRows(rows.into_iter().collect())
    }

    /// Builds raw pre-formatted byte payload insert data.
    pub fn bytes(bytes: impl Into<Bytes>) -> Self {
        Self::Bytes(bytes.into())
    }

    /// Builds streaming raw pre-formatted byte payload insert data.
    pub fn stream(stream: ByteStream) -> Self {
        Self::Stream(stream)
    }

    /// Opens a local file and streams its raw bytes in O(1) memory (64 KiB chunks) without
    /// buffering the entire file. Pair with `InsertOptions::default().with_format(...)`.
    pub async fn from_file(path: impl AsRef<Path>) -> Result<Self> {
        const FILE_CHUNK_BYTES: usize = 64 * 1024;
        let mut file = tokio::fs::File::open(path).await?;
        let (tx, rx) = mpsc::channel::<Result<Bytes>>(8);
        tokio::spawn(async move {
            let mut buf = vec![0u8; FILE_CHUNK_BYTES];
            loop {
                match file.read(&mut buf).await {
                    Ok(0) => break,
                    Ok(n) => {
                        if tx
                            .send(Ok(Bytes::copy_from_slice(&buf[..n])))
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                    Err(e) => {
                        let _ = tx.send(Err(Error::Io(e))).await;
                        break;
                    }
                }
            }
        });
        struct RxStream(mpsc::Receiver<Result<Bytes>>);
        impl Stream for RxStream {
            type Item = Result<Bytes>;
            fn poll_next(
                mut self: Pin<&mut Self>,
                cx: &mut Context<'_>,
            ) -> Poll<Option<Self::Item>> {
                self.0.poll_recv(cx)
            }
        }
        Ok(Self::Stream(Box::pin(RxStream(rx))))
    }
}

impl From<Vec<Vec<Value>>> for InsertData {
    fn from(rows: Vec<Vec<Value>>) -> Self {
        Self::Rows(rows)
    }
}

impl From<&[Vec<Value>]> for InsertData {
    fn from(rows: &[Vec<Value>]) -> Self {
        Self::Rows(rows.to_vec())
    }
}

impl<const N: usize> From<[Vec<Value>; N]> for InsertData {
    fn from(rows: [Vec<Value>; N]) -> Self {
        Self::Rows(rows.into_iter().collect())
    }
}

impl From<&[&[Value]]> for InsertData {
    fn from(rows: &[&[Value]]) -> Self {
        Self::Rows(rows.iter().map(|r| r.to_vec()).collect())
    }
}

impl From<Vec<BTreeMap<String, Value>>> for InsertData {
    fn from(rows: Vec<BTreeMap<String, Value>>) -> Self {
        Self::NamedRows(rows)
    }
}

impl From<Bytes> for InsertData {
    fn from(bytes: Bytes) -> Self {
        Self::Bytes(bytes)
    }
}

impl From<Vec<u8>> for InsertData {
    fn from(bytes: Vec<u8>) -> Self {
        Self::Bytes(Bytes::from(bytes))
    }
}

impl From<&[u8]> for InsertData {
    fn from(bytes: &[u8]) -> Self {
        Self::Bytes(Bytes::copy_from_slice(bytes))
    }
}

impl From<String> for InsertData {
    fn from(text: String) -> Self {
        Self::Bytes(Bytes::from(text.into_bytes()))
    }
}

impl From<&str> for InsertData {
    fn from(text: &str) -> Self {
        Self::Bytes(Bytes::copy_from_slice(text.as_bytes()))
    }
}

impl From<ByteStream> for InsertData {
    fn from(stream: ByteStream) -> Self {
        Self::Stream(stream)
    }
}

/// Options for [`crate::Client::insert_with`] and [`crate::Executor::insert_with`].
#[derive(Debug, Clone, Default)]
pub struct InsertOptions {
    /// Optional explicit column list (safely quoted via `quote_identifier`).
    pub columns: Vec<String>,
    /// Wire input format (`Format::SqlValues` by default for rows; required for raw bytes/streams).
    pub format: Option<Format>,
    /// Optional row flush threshold for row-based streaming inserts (default `1000`).
    pub batch_size: Option<usize>,
    /// Override target database for stateless inserts.
    pub database: Option<String>,
    /// Named SQL bind parameters sent as `param_<name>` HTTP query parameters.
    pub params: BTreeMap<String, Value>,
    /// Override read-only mode (if `Some(true)`, rejected explicitly as `InvalidConfig`).
    pub read_only: Option<bool>,
    /// Override per-request timeout.
    pub timeout: Option<Duration>,
    /// Extra per-request HTTP headers.
    pub headers: BTreeMap<String, String>,
    /// Per-request CoordinatorDB `SETTINGS` merged over client-scoped settings (e.g. `async_insert`, `wait_for_async_insert`).
    pub settings: BTreeMap<String, String>,
    /// Optional per-request query correlation ID (`X-CoordinatorDB-Query-Id`).
    pub query_id: Option<String>,
}

impl InsertOptions {
    /// Sets explicit target column names (quoted safely via `quote_identifier`).
    pub fn with_columns(mut self, cols: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.columns = cols.into_iter().map(Into::into).collect();
        self
    }

    /// Sets the input wire [`Format`] (e.g. `Format::Parquet`, `Format::JsonLines`, `Format::Csv`, `Format::Tsv`, `Format::SqlValues`).
    pub fn with_format(mut self, format: Format) -> Self {
        self.format = Some(format);
        self
    }

    /// Sets the flush threshold in rows for row-based streaming inserts.
    pub fn with_batch_size(mut self, batch_size: usize) -> Self {
        self.batch_size = Some(batch_size);
        self
    }

    /// Overrides the target database for stateless inserts.
    pub fn with_database(mut self, db: impl Into<String>) -> Self {
        self.database = Some(db.into());
        self
    }

    /// Adds a named `param_<name>` parameter.
    pub fn with_param(mut self, name: impl Into<String>, value: impl Into<Value>) -> Self {
        self.params.insert(name.into(), value.into());
        self
    }

    /// Overrides the per-request timeout.
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// Adds a per-request HTTP header.
    pub fn with_header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.insert(name.into(), value.into());
        self
    }

    /// Adds multiple per-request HTTP headers.
    pub fn with_headers(
        mut self,
        headers: impl IntoIterator<Item = (impl Into<String>, impl Into<String>)>,
    ) -> Self {
        for (k, v) in headers {
            self.headers.insert(k.into(), v.into());
        }
        self
    }

    /// Sets read-only flag override.
    pub fn read_only(mut self, ro: bool) -> Self {
        self.read_only = Some(ro);
        self
    }

    /// Adds a per-request CoordinatorDB `SETTINGS` entry (e.g. `async_insert`, `wait_for_async_insert`).
    pub fn with_setting(mut self, name: impl Into<String>, value: impl Into<SettingValue>) -> Self {
        self.settings
            .insert(name.into(), value.into().into_string());
        self
    }

    /// Merges multiple per-request CoordinatorDB `SETTINGS` entries.
    pub fn with_settings<K, V>(mut self, settings: impl IntoIterator<Item = (K, V)>) -> Self
    where
        K: Into<String>,
        V: Into<SettingValue>,
    {
        for (k, v) in settings {
            self.settings.insert(k.into(), v.into().into_string());
        }
        self
    }

    /// Sets a per-request query correlation ID (`X-CoordinatorDB-Query-Id`).
    pub fn with_query_id(mut self, id: impl Into<String>) -> Self {
        self.query_id = Some(id.into());
        self
    }
}

/// Options for streaming batch inserts (`batch(target, BatchOptions)`).
#[derive(Debug, Clone)]
pub struct BatchOptions {
    /// Optional explicit column list when targeting a table name (safely quoted via `quote_identifier`).
    pub columns: Vec<String>,
    /// Wire format for streaming rows (`Format::SqlValues` by default; also supports `Format::Tsv`).
    pub format: Format,
    /// Optional flush threshold in rows (for streaming chunking).
    pub batch_size: usize,
    /// Override target database for stateless batch inserts.
    pub database: Option<String>,
    /// Extra HTTP headers for the batch request.
    pub headers: BTreeMap<String, String>,
    /// Per-request CoordinatorDB `SETTINGS` merged over client-scoped settings.
    pub settings: BTreeMap<String, String>,
    /// Optional query correlation ID (`X-CoordinatorDB-Query-Id`).
    pub query_id: Option<String>,
    /// Optional timeout for the streaming batch request.
    pub timeout: Option<Duration>,
}

impl Default for BatchOptions {
    fn default() -> Self {
        Self {
            columns: Vec::new(),
            format: Format::SqlValues,
            batch_size: 1000,
            database: None,
            headers: BTreeMap::new(),
            settings: BTreeMap::new(),
            query_id: None,
            timeout: None,
        }
    }
}

impl BatchOptions {
    /// Sets explicit target column names (quoted via `quote_identifier`).
    pub fn with_columns(mut self, cols: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.columns = cols.into_iter().map(Into::into).collect();
        self
    }

    /// Sets the wire format (`Format::SqlValues` or `Format::Tsv`).
    pub fn with_format(mut self, format: Format) -> Self {
        self.format = format;
        self
    }

    /// Sets the row flush threshold.
    pub fn with_batch_size(mut self, batch_size: usize) -> Self {
        self.batch_size = batch_size;
        self
    }

    /// Overrides the target database for stateless batches.
    pub fn with_database(mut self, db: impl Into<String>) -> Self {
        self.database = Some(db.into());
        self
    }

    /// Overrides the timeout for this batch.
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// Adds a header for this batch request.
    pub fn with_header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.insert(name.into(), value.into());
        self
    }

    /// Adds a per-request CoordinatorDB `SETTINGS` entry for this batch request.
    pub fn with_setting(mut self, name: impl Into<String>, value: impl Into<SettingValue>) -> Self {
        self.settings
            .insert(name.into(), value.into().into_string());
        self
    }

    /// Merges multiple per-request CoordinatorDB `SETTINGS` entries for this batch request.
    pub fn with_settings<K, V>(mut self, settings: impl IntoIterator<Item = (K, V)>) -> Self
    where
        K: Into<String>,
        V: Into<SettingValue>,
    {
        for (k, v) in settings {
            self.settings.insert(k.into(), v.into().into_string());
        }
        self
    }

    /// Sets a query correlation ID (`X-CoordinatorDB-Query-Id`) for this batch request.
    pub fn with_query_id(mut self, id: impl Into<String>) -> Self {
        self.query_id = Some(id.into());
        self
    }
}

/// Parses a canonical CoordinatorDB DSN into [`Options`].
///
/// Supported schemes:
/// - `coordinatordb://...`
/// - `http://...`
/// - `https://...`
/// - `coordinatordb+http://...`
/// - `coordinatordb+https://...`
///
/// # Examples
///
/// ```
/// use std::time::Duration;
/// use coordinatordb::parse_dsn;
///
/// # fn main() -> coordinatordb::Result<()> {
/// let opts = parse_dsn(
///     "coordinatordb://analyst:secret@node1:24702,node2:24702/analytics?read_only=true&query_timeout=5s&header.X-Team=core",
/// )?;
/// assert_eq!(opts.database, "analytics");
/// assert_eq!(opts.addrs, vec!["node1:24702", "node2:24702"]);
/// assert_eq!(opts.auth.username, "analyst");
/// assert!(opts.read_only);
/// assert_eq!(opts.query_timeout, Some(Duration::from_secs(5)));
/// assert_eq!(opts.headers.get("X-Team").map(String::as_str), Some("core"));
/// # Ok(())
/// # }
/// ```
pub fn parse_dsn(dsn: &str) -> Result<Options> {
    let trimmed = dsn.trim();
    if trimmed.is_empty() {
        return Err(Error::InvalidConfig("empty DSN".to_string()));
    }

    let scheme_end = trimmed
        .find("://")
        .ok_or_else(|| Error::InvalidConfig(format!("missing scheme in DSN {dsn:?}")))?;
    let raw_scheme = trimmed[..scheme_end].to_ascii_lowercase();
    let (scheme_ssl, explicit_https_scheme) = match raw_scheme.as_str() {
        "coordinatordb" | "http" | "coordinatordb+http" => (false, false),
        "https" | "coordinatordb+https" => (true, true),
        other => {
            return Err(Error::InvalidConfig(format!(
                "unsupported DSN scheme {other:?}"
            )));
        }
    };

    let after_scheme = &trimmed[scheme_end + 3..];
    // Split off query and fragment cleanly before multi-host parsing.
    let (before_frag, _frag) = match after_scheme.find('#') {
        Some(idx) => (&after_scheme[..idx], Some(&after_scheme[idx + 1..])),
        None => (after_scheme, None),
    };
    let (authority_and_path, raw_query) = match before_frag.find('?') {
        Some(idx) => (&before_frag[..idx], Some(&before_frag[idx + 1..])),
        None => (before_frag, None),
    };
    let (raw_authority, raw_path) = match authority_and_path.find('/') {
        Some(idx) => (&authority_and_path[..idx], &authority_and_path[idx..]),
        None => (authority_and_path, ""),
    };

    // Split userinfo from host list (use rfind('@') in case userinfo had unencoded characters).
    let (raw_userinfo, raw_hosts) = match raw_authority.rfind('@') {
        Some(idx) => (Some(&raw_authority[..idx]), &raw_authority[idx + 1..]),
        None => (None, raw_authority),
    };

    let mut opts = Options {
        addrs: Vec::new(),
        ..Options::default()
    };

    if let Some(ui) = raw_userinfo {
        if let Some(colon) = ui.find(':') {
            opts.auth.username = percent_decode(&ui[..colon], false)?;
            opts.auth.password = percent_decode(&ui[colon + 1..], false)?;
        } else {
            opts.auth.username = percent_decode(ui, false)?;
        }
    }

    // Parse path segment as database name (must be single segment; optional single trailing slash allowed).
    if !raw_path.is_empty() && raw_path != "/" {
        let stripped = raw_path.strip_prefix('/').unwrap_or(raw_path);
        let stripped = stripped.strip_suffix('/').unwrap_or(stripped);
        if stripped.contains('/') {
            return Err(Error::InvalidConfig(format!(
                "multi-segment database path {raw_path:?} is invalid (use path_prefix for reverse proxies)"
            )));
        }
        if !stripped.is_empty() {
            opts.database = percent_decode(stripped, false)?;
        }
    }

    // Parse query parameters deterministically: collect canonical vs alias keys, rejecting unknown keys.
    let mut explicit_ssl: Option<bool> = None;
    let mut canonical_seen = BTreeMap::<String, String>::new();
    let mut alias_seen = BTreeMap::<String, String>::new();

    if let Some(q) = raw_query {
        for pair in q.split('&') {
            if pair.is_empty() {
                continue;
            }
            let (raw_k, raw_v) = match pair.find('=') {
                Some(eq) => (&pair[..eq], &pair[eq + 1..]),
                None => (pair, ""),
            };
            let key = percent_decode(raw_k, true)?;
            let val = percent_decode(raw_v, true)?;

            if let Some(hdr_name) = strip_header_prefix(&key) {
                if hdr_name.is_empty() {
                    return Err(Error::InvalidConfig("empty custom header name".to_string()));
                }
                opts.headers.insert(hdr_name.to_string(), val);
                continue;
            }

            let lower = key.to_ascii_lowercase();
            let (canon, is_canonical) = match lower.as_str() {
                "user" => ("user", true),
                "username" => ("user", false),
                "password" => ("password", true),
                "database" => ("database", true),
                "db" => ("database", false),
                "ssl" => ("ssl", true),
                "tls" => ("ssl", false),
                "ssl_ca" => ("ssl_ca", true),
                "sslca" | "tls_ca" => ("ssl_ca", false),
                "ssl_cert" => ("ssl_cert", true),
                "sslcert" | "tls_cert" => ("ssl_cert", false),
                "ssl_key" => ("ssl_key", true),
                "sslkey" | "tls_key" => ("ssl_key", false),
                "ssl_verify" => ("ssl_verify", true),
                "sslverify" => ("ssl_verify", false),
                "connect_timeout" => ("connect_timeout", true),
                "connecttimeout" => ("connect_timeout", false),
                "query_timeout" => ("query_timeout", true),
                "querytimeout" | "socket_timeout" | "sockettimeout" => ("query_timeout", false),
                "session_timeout" => ("session_timeout", true),
                "sessiontimeout" => ("session_timeout", false),
                "read_only" => ("read_only", true),
                "readonly" => ("read_only", false),
                "path_prefix" => ("path_prefix", true),
                "pathprefix" => ("path_prefix", false),
                "client_name" => ("client_name", true),
                "clientname" => ("client_name", false),
                _ => {
                    return Err(Error::InvalidConfig(format!(
                        "unknown DSN query parameter {key:?}"
                    )));
                }
            };

            if is_canonical {
                canonical_seen.insert(canon.to_string(), val);
            } else {
                alias_seen.insert(canon.to_string(), val);
            }
        }
    }

    // Merge deterministically: canonical snake_case wins over alias.
    let mut merged = alias_seen;
    for (k, v) in canonical_seen {
        merged.insert(k, v);
    }

    for (k, v) in merged {
        match k.as_str() {
            "user" => opts.auth.username = v,
            "password" => opts.auth.password = v,
            "database" => {
                if v.is_empty() {
                    return Err(Error::InvalidConfig(
                        "database parameter cannot be empty".into(),
                    ));
                }
                opts.database = v;
            }
            "ssl" => explicit_ssl = Some(parse_bool(&v, "ssl")?),
            "ssl_ca" => {
                if !v.is_empty() {
                    opts.tls.ca_path = Some(PathBuf::from(v));
                }
            }
            "ssl_cert" => {
                if !v.is_empty() {
                    opts.tls.cert_path = Some(PathBuf::from(v));
                }
            }
            "ssl_key" => {
                if !v.is_empty() {
                    opts.tls.key_path = Some(PathBuf::from(v));
                }
            }
            "ssl_verify" => opts.tls.verify = parse_bool(&v, "ssl_verify")?,
            "connect_timeout" => {
                let d = parse_duration_ms(&v, "connect_timeout", false)?;
                opts.connect_timeout = d;
            }
            "query_timeout" => {
                let d = parse_duration_ms(&v, "query_timeout", true)?;
                opts.query_timeout = if d.is_zero() { None } else { Some(d) };
            }
            "session_timeout" => {
                let secs = parse_duration_secs(&v, "session_timeout")?;
                opts.session_timeout_secs = secs;
            }
            "read_only" => opts.read_only = parse_bool(&v, "read_only")?,
            "path_prefix" => opts.path_prefix = normalize_path_prefix(&v),
            "client_name" => opts.client_name = v,
            _ => unreachable!(),
        }
    }

    // Resolve TLS state & check conflicts.
    if explicit_https_scheme && explicit_ssl == Some(false) {
        return Err(Error::InvalidConfig(
            "https scheme conflicts with ssl=false".to_string(),
        ));
    }
    let has_tls_material = opts.tls.has_custom_material();
    if explicit_ssl == Some(false) && has_tls_material {
        return Err(Error::InvalidConfig(
            "ssl=false conflicts with ssl_ca / ssl_cert / ssl_key".to_string(),
        ));
    }
    opts.tls.enabled = explicit_ssl.unwrap_or(scheme_ssl || has_tls_material);

    // Parse host list (comma-separated cluster hosts).
    let hosts_trimmed = raw_hosts.trim();
    if hosts_trimmed.is_empty() {
        let port = if opts.tls.enabled {
            DEFAULT_HTTPS_PORT
        } else {
            DEFAULT_PORT
        };
        opts.addrs.push(format!("{DEFAULT_HOST}:{port}"));
    } else {
        for part in hosts_trimmed.split(',') {
            let p = part.trim();
            if p.is_empty() {
                return Err(Error::InvalidConfig("empty host in DSN".to_string()));
            }
            // Validate each host[:port] immediately.
            let ep = parse_host_port(p, opts.tls.enabled, &opts.path_prefix)?;
            opts.addrs.push(ep.authority());
        }
    }

    // Run final validation (mTLS pairing, session_timeout, endpoints).
    let _ = opts.resolve_endpoints()?;
    Ok(opts)
}

fn strip_header_prefix(key: &str) -> Option<&str> {
    let bytes = key.as_bytes();
    if bytes.len() > 7 && bytes[..7].eq_ignore_ascii_case(b"header.") {
        Some(&key[7..])
    } else {
        None
    }
}

/// Normalizes a reverse-proxy path prefix to `""` or `"/prefix"` without a trailing slash.
pub fn normalize_path_prefix(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed == "/" {
        return String::new();
    }
    let trimmed = trimmed.trim_end_matches('/');
    if trimmed.is_empty() {
        return String::new();
    }
    if trimmed.starts_with('/') {
        trimmed.to_string()
    } else {
        format!("/{trimmed}")
    }
}

fn parse_single_endpoint(raw: &str, tls_enabled: bool, path_prefix: &str) -> Result<Endpoint> {
    if raw.contains("://") {
        let parsed = url::Url::parse(raw)
            .map_err(|e| Error::InvalidConfig(format!("invalid endpoint URL {raw:?}: {e}")))?;
        let scheme = match parsed.scheme() {
            "http" | "coordinatordb" | "coordinatordb+http" => {
                if tls_enabled {
                    "https"
                } else {
                    "http"
                }
            }
            "https" | "coordinatordb+https" => "https",
            other => {
                return Err(Error::InvalidConfig(format!(
                    "unsupported endpoint scheme {other:?}"
                )));
            }
        };
        let host = parsed
            .host_str()
            .ok_or_else(|| Error::InvalidConfig(format!("missing host in {raw:?}")))?
            .trim_start_matches('[')
            .trim_end_matches(']')
            .to_string();
        let port = parsed.port().unwrap_or(if scheme == "https" {
            DEFAULT_HTTPS_PORT
        } else {
            DEFAULT_PORT
        });
        let ep_prefix = if !path_prefix.is_empty() {
            path_prefix.to_string()
        } else {
            normalize_path_prefix(parsed.path())
        };
        return Ok(Endpoint {
            scheme: scheme.to_string(),
            host,
            port,
            path_prefix: ep_prefix,
        });
    }
    parse_host_port(raw, tls_enabled, path_prefix)
}

fn parse_host_port(raw: &str, tls_enabled: bool, path_prefix: &str) -> Result<Endpoint> {
    let scheme = if tls_enabled { "https" } else { "http" };
    let default_port = if tls_enabled {
        DEFAULT_HTTPS_PORT
    } else {
        DEFAULT_PORT
    };

    let (host, port) = if let Some(rest) = raw.strip_prefix('[') {
        let close = rest
            .find(']')
            .ok_or_else(|| Error::InvalidConfig(format!("unclosed IPv6 bracket in {raw:?}")))?;
        let ipv6 = &rest[..close];
        if ipv6.is_empty() {
            return Err(Error::InvalidConfig(format!("empty IPv6 host in {raw:?}")));
        }
        let after = &rest[close + 1..];
        let port = if after.is_empty() {
            default_port
        } else if let Some(p) = after.strip_prefix(':') {
            parse_port(p, raw)?
        } else {
            return Err(Error::InvalidConfig(format!("invalid host:port {raw:?}")));
        };
        (ipv6.to_string(), port)
    } else if let Some(colon) = raw.rfind(':') {
        // Distinguish bare IPv6 without brackets (multiple colons) vs host:port.
        if raw[..colon].contains(':') {
            (raw.to_string(), default_port)
        } else {
            let h = &raw[..colon];
            if h.is_empty() {
                return Err(Error::InvalidConfig(format!("empty host in {raw:?}")));
            }
            let p = parse_port(&raw[colon + 1..], raw)?;
            (h.to_string(), p)
        }
    } else {
        (raw.to_string(), default_port)
    };

    Ok(Endpoint {
        scheme: scheme.to_string(),
        host,
        port,
        path_prefix: path_prefix.to_string(),
    })
}

fn parse_port(s: &str, full: &str) -> Result<u16> {
    let port: u32 = s
        .parse()
        .map_err(|_| Error::InvalidConfig(format!("invalid port in {full:?}")))?;
    if port == 0 || port > 65535 {
        return Err(Error::InvalidConfig(format!(
            "port out of range (1..=65535) in {full:?}"
        )));
    }
    Ok(port as u16)
}

fn parse_bool(s: &str, key: &str) -> Result<bool> {
    match s.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Ok(true),
        "0" | "false" | "no" | "off" => Ok(false),
        _ => Err(Error::InvalidConfig(format!(
            "invalid boolean value {s:?} for {key}"
        ))),
    }
}

/// Parses a duration in milliseconds (bare integer ms, or human/fractional/compound e.g. `500ms`, `1.5s`, `1m30s`, `1h`).
pub fn parse_duration_ms(s: &str, key: &str, allow_zero: bool) -> Result<Duration> {
    let trimmed = s.trim();
    if trimmed.is_empty() {
        return Err(Error::InvalidConfig(format!("empty duration for {key}")));
    }
    if trimmed.starts_with('-') {
        return Err(Error::InvalidConfig(format!(
            "negative duration {s:?} for {key}"
        )));
    }
    if trimmed.chars().all(|c| c.is_ascii_digit()) {
        let ms: u64 = trimmed
            .parse()
            .map_err(|_| Error::InvalidConfig(format!("invalid duration {s:?} for {key}")))?;
        if ms == 0 && !allow_zero {
            return Err(Error::InvalidConfig(format!(
                "{key} must be greater than zero"
            )));
        }
        return Ok(Duration::from_millis(ms));
    }
    let dur = parse_human_duration(trimmed, key)?;
    if dur.is_zero() && !allow_zero {
        return Err(Error::InvalidConfig(format!(
            "{key} must be greater than zero"
        )));
    }
    Ok(dur)
}

/// Parses a duration in positive integer seconds (bare integer seconds, or human/compound e.g. `60s`, `1m30s`, `2m`).
pub fn parse_duration_secs(s: &str, key: &str) -> Result<u64> {
    let trimmed = s.trim();
    if trimmed.is_empty() || trimmed.starts_with('-') {
        return Err(Error::InvalidConfig(format!(
            "invalid positive duration {s:?} for {key}"
        )));
    }
    if trimmed.chars().all(|c| c.is_ascii_digit()) {
        let secs: u64 = trimmed
            .parse()
            .map_err(|_| Error::InvalidConfig(format!("invalid duration {s:?} for {key}")))?;
        if secs == 0 {
            return Err(Error::InvalidConfig(format!("{key} must be > 0")));
        }
        return Ok(secs);
    }
    let dur = parse_human_duration(trimmed, key)?;
    let secs = dur.as_secs();
    if secs == 0 || dur.subsec_nanos() != 0 {
        return Err(Error::InvalidConfig(format!(
            "{key} must be a positive whole number of seconds, got {s:?}"
        )));
    }
    Ok(secs)
}

fn parse_human_duration(s: &str, key: &str) -> Result<Duration> {
    let bytes = s.as_bytes();
    let mut i = 0usize;
    let mut total_nanos: f64 = 0.0;
    let mut parts = 0usize;

    while i < bytes.len() {
        let num_start = i;
        let mut saw_dot = false;
        while i < bytes.len() {
            let b = bytes[i];
            if b.is_ascii_digit() {
                i += 1;
            } else if b == b'.' && !saw_dot {
                saw_dot = true;
                i += 1;
            } else {
                break;
            }
        }
        if i == num_start {
            return Err(Error::InvalidConfig(format!(
                "invalid duration {s:?} for {key}"
            )));
        }
        let val: f64 = s[num_start..i]
            .parse()
            .map_err(|_| Error::InvalidConfig(format!("invalid duration {s:?} for {key}")))?;
        if !val.is_finite() || val < 0.0 {
            return Err(Error::InvalidConfig(format!(
                "invalid duration {s:?} for {key}"
            )));
        }

        let unit_start = i;
        while i < bytes.len() && bytes[i].is_ascii_alphabetic() {
            i += 1;
        }
        let unit = &s[unit_start..i];
        let mult_ns: f64 = match unit.to_ascii_lowercase().as_str() {
            "ns" => 1.0,
            "us" => 1_000.0,
            "ms" => 1_000_000.0,
            "s" => 1_000_000_000.0,
            "m" => 60.0 * 1_000_000_000.0,
            "h" => 3600.0 * 1_000_000_000.0,
            _ => {
                return Err(Error::InvalidConfig(format!(
                    "unknown duration unit {unit:?} in {s:?} for {key}"
                )));
            }
        };
        total_nanos += val * mult_ns;
        parts += 1;
    }

    if parts == 0 || !total_nanos.is_finite() || total_nanos > (u64::MAX as f64) {
        return Err(Error::InvalidConfig(format!(
            "invalid duration {s:?} for {key}"
        )));
    }
    Ok(Duration::from_nanos(total_nanos.round() as u64))
}

fn percent_decode(input: &str, plus_as_space: bool) -> Result<String> {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' if plus_as_space => {
                out.push(b' ');
                i += 1;
            }
            b'%' => {
                if i + 2 >= bytes.len() {
                    return Err(Error::InvalidConfig(format!(
                        "incomplete percent-escape in {input:?}"
                    )));
                }
                let hi = hex_val(bytes[i + 1]).ok_or_else(|| {
                    Error::InvalidConfig(format!("invalid percent-escape in {input:?}"))
                })?;
                let lo = hex_val(bytes[i + 2]).ok_or_else(|| {
                    Error::InvalidConfig(format!("invalid percent-escape in {input:?}"))
                })?;
                out.push((hi << 4) | lo);
                i += 3;
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8(out)
        .map_err(|_| Error::InvalidConfig(format!("invalid UTF-8 in percent-encoded {input:?}")))
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// Case-insensitively merges header layers; later layers override earlier layers.
pub(crate) fn merge_headers_case_insensitive<'a>(
    layers: impl IntoIterator<Item = &'a BTreeMap<String, String>>,
) -> BTreeMap<String, String> {
    let mut lower_to_key = BTreeMap::<String, String>::new();
    let mut out = BTreeMap::<String, String>::new();
    for layer in layers {
        for (k, v) in layer {
            let lower = k.to_ascii_lowercase();
            if let Some(prev_key) = lower_to_key.insert(lower, k.clone()) {
                if prev_key != *k {
                    out.remove(&prev_key);
                }
            }
            out.insert(k.clone(), v.clone());
        }
    }
    out
}
