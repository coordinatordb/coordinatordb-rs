//! Client configuration, canonical DSN parser, TLS/mTLS, retry, query, session, and transaction options.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Duration;

use crate::error::{Error, Result};
use crate::format::Format;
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
    /// Reverse-proxy path prefix (normalized to `""` or `"/prefix"`).
    pub path_prefix: String,
    /// Custom `User-Agent` / client name (defaults to `coordinatordb-rs/<version>`).
    pub client_name: String,
    /// Extra static HTTP headers sent on every request.
    pub headers: BTreeMap<String, String>,
    /// Opt-in retry policy for safe read-only queries and `ping`.
    pub retry: RetryPolicy,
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
            path_prefix: String::new(),
            client_name: DEFAULT_USER_AGENT.to_string(),
            headers: BTreeMap::new(),
            retry: RetryPolicy::default(),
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

/// Options for starting an interactive MVCC transaction (`begin_tx` / `tx`).
#[derive(Debug, Clone)]
pub struct TxOptions {
    /// Start transaction with `BEGIN READ ONLY`.
    pub read_only: bool,
    /// Requested isolation level (only `Default`, `RepeatableRead`, `Snapshot` are accepted).
    pub isolation: IsolationLevel,
    /// Override session idle timeout for an owned session.
    pub session_timeout_secs: Option<u64>,
    /// Callback-level retry count on `TRANSACTION_CONFLICT` (`1110`, HTTP `409`) inside `client.tx(...)`.
    pub max_retries: u32,
    /// Base delay for conflict retry exponential backoff (default `25ms`).
    pub retry_base_delay: Duration,
    /// Max delay for conflict retry backoff (default `1s`).
    pub retry_max_delay: Duration,
    /// Extra headers for an owned transaction session.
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

/// Per-query execution options (`exec_with`, `query_with`, `export_stream`, `insert_stream`).
#[derive(Debug, Clone, Default)]
pub struct QueryOptions {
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
    /// Preserve raw `Vec<u8>` bytes for `String`/`FixedString` columns (and inside composites).
    pub raw_strings: bool,
}

impl QueryOptions {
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

    /// Convenience builder enabling read-only HTTP `GET` mode.
    pub fn read_only(mut self, ro: bool) -> Self {
        self.read_only = Some(ro);
        self
    }

    /// Convenience builder setting raw lossless binary string mode.
    pub fn raw_strings(mut self, raw: bool) -> Self {
        self.raw_strings = raw;
        self
    }
}

/// Options for streaming batch inserts (`prepare_batch`).
#[derive(Debug, Clone)]
pub struct BatchOptions {
    /// Wire format for streaming rows (`Format::SqlValues` by default; also supports `Format::Tsv`).
    pub format: Format,
    /// Optional flush threshold in rows (for streaming chunking).
    pub batch_size: usize,
    /// Override target database for stateless batch inserts.
    pub database: Option<String>,
    /// Extra HTTP headers for the batch request.
    pub headers: BTreeMap<String, String>,
    /// Optional timeout for the streaming batch request.
    pub timeout: Option<Duration>,
}

impl Default for BatchOptions {
    fn default() -> Self {
        Self {
            format: Format::SqlValues,
            batch_size: 1000,
            database: None,
            headers: BTreeMap::new(),
            timeout: None,
        }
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
