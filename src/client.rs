//! High-level async [`Client`] for CoordinatorDB (Variant 3: Immutable Scoped Client & Short Methods,
//! `CLIENT_CONTRACT.md` §9).

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::batch::Batch;
use crate::error::{Error, Result};
use crate::executor::{build_table_insert_sql, bytes_to_byte_stream};
use crate::format::Format;
use crate::hooks::{HookedTransport, Hooks};
use crate::options::{
    merge_headers_case_insensitive, merge_settings, parse_dsn, validate_query_id, BatchOptions,
    InsertData, InsertOptions, Options, RequestOptions, SessionOptions, SettingValue, TxOptions,
};
use crate::rows::{drain_stream_checked, ExecResult, ExportResult, InsertResult, QueryResult};
use crate::session::{encode_params, Session};
use crate::sql::{
    bind_positional_args, normalize_batch_insert_sql, prepare_for_format,
    prepare_for_tsv_with_types,
};
use crate::transport::{
    InsertRequest, PingResult, ResponseMeta, RetryTransport, Transport, TransportRequest,
};
use crate::transport_http::HttpTransport;
use crate::tsv::ByteStream;
use crate::tx::{run_tx_on_session, Tx};

/// High-level async CoordinatorDB client implementing [`crate::Executor`].
///
/// Cheaply cloneable (`Arc`-backed) and `Send + Sync` for concurrent use across Tokio tasks.
///
/// Immutable scoped modifiers ([`Client::with_database`], [`Client::with_read_only`],
/// [`Client::with_timeout`], [`Client::with_headers`], [`Client::with_header`],
/// [`Client::with_setting`], [`Client::with_settings`], [`Client::with_compression`],
/// [`Client::with_query_id`], [`Client::with_hook`], [`Client::with_raw_strings`]) return
/// lightweight scoped clones sharing the exact same underlying transport connection pool without
/// tearing it down on scoped [`Client::close`].
///
/// # Examples
///
/// ```no_run
/// use std::time::Duration;
/// use coordinatordb::Client;
///
/// # async fn example() -> coordinatordb::Result<()> {
/// let db = Client::connect("coordinatordb://127.0.0.1:24702/default")?;
/// let analytics = db
///     .with_database("analytics")
///     .with_read_only(true)
///     .with_timeout(Duration::from_secs(5));
///
/// let count: u64 = analytics.query("SELECT count() FROM events").await?.scalar().await?;
/// println!("events = {count}");
///
/// analytics.close().await?;
/// db.close().await?;
/// # Ok(())
/// # }
/// ```
#[derive(Debug, Clone)]
pub struct Client {
    /// Shared underlying transport pool (HttpTransport or custom Transport, optionally wrapped in RetryTransport).
    base_transport: Arc<dyn Transport>,
    /// Effective transport (either `base_transport` directly or wrapped with `HookedTransport`).
    transport: Arc<dyn Transport>,
    /// Immutable scoped options for this client handle.
    options: Arc<Options>,
    /// Primary resolved endpoint base URL (used for pre-request hook events).
    default_endpoint: Arc<str>,
    /// True only on root clients created via `connect`/`from_options`/`with_transport`.
    owns_transport: bool,
    /// Shared closed flag for the root transport owner.
    root_closed: Arc<AtomicBool>,
    /// Handle-local closed flag (independent on scoped clones so scoped `close()` never closes root).
    local_closed: Arc<AtomicBool>,
}

impl Client {
    /// Connects to CoordinatorDB from a canonical DSN string
    /// (`coordinatordb://...`, `http://...`, `https://...`, `coordinatordb+http://...`, `coordinatordb+https://...`).
    ///
    /// See [`crate::parse_dsn`] for supported query parameters and [`Client::from_options`] for
    /// programmatic configuration.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use coordinatordb::Client;
    ///
    /// # async fn example() -> coordinatordb::Result<()> {
    /// let db = Client::connect("coordinatordb://analyst:secret@127.0.0.1:24702/app")?;
    /// assert!(db.ping().await?.ok);
    /// # Ok(())
    /// # }
    /// ```
    pub fn connect(dsn: &str) -> Result<Self> {
        let opts = parse_dsn(dsn)?;
        Self::from_options(opts)
    }

    /// Creates a CoordinatorDB client from explicit [`Options`].
    pub fn from_options(options: Options) -> Result<Self> {
        let endpoints = options.resolve_endpoints()?;
        let default_endpoint: Arc<str> = endpoints
            .first()
            .map(|e| e.base_url())
            .unwrap_or_default()
            .into();
        let http = HttpTransport::new(&options)?;
        let base: Arc<dyn Transport> = Arc::new(http);
        let base_transport = if options.retry.max_retries > 0 {
            Arc::new(RetryTransport::new(base, options.retry.clone())) as Arc<dyn Transport>
        } else {
            base
        };
        let transport = HookedTransport::wrap(
            Arc::clone(&base_transport),
            Arc::from(options.hooks.clone()),
            default_endpoint.to_string(),
            &options.path_prefix,
            options.auth.is_configured(),
        );
        let closed = Arc::new(AtomicBool::new(false));
        Ok(Self {
            base_transport,
            transport,
            options: Arc::new(options),
            default_endpoint,
            owns_transport: true,
            root_closed: Arc::clone(&closed),
            local_closed: closed,
        })
    }

    /// Creates a client backed by a custom or middleware-wrapped [`Transport`]
    /// (for OpenTelemetry tracing, metrics, logging, or unit-test mocks).
    pub fn with_transport(options: Options, transport: Arc<dyn Transport>) -> Result<Self> {
        let endpoints = options.resolve_endpoints()?;
        let default_endpoint: Arc<str> = endpoints
            .first()
            .map(|e| e.base_url())
            .unwrap_or_default()
            .into();
        let base_transport = if options.retry.max_retries > 0 {
            Arc::new(RetryTransport::new(transport, options.retry.clone())) as Arc<dyn Transport>
        } else {
            transport
        };
        let effective = HookedTransport::wrap(
            Arc::clone(&base_transport),
            Arc::from(options.hooks.clone()),
            default_endpoint.to_string(),
            &options.path_prefix,
            options.auth.is_configured(),
        );
        let closed = Arc::new(AtomicBool::new(false));
        Ok(Self {
            base_transport,
            transport: effective,
            options: Arc::new(options),
            default_endpoint,
            owns_transport: true,
            root_closed: Arc::clone(&closed),
            local_closed: closed,
        })
    }

    // -------------------------------------------------------------------------
    // Lifecycle, Health & Inspection (`CLIENT_CONTRACT.md` §9.1)
    // -------------------------------------------------------------------------

    /// Returns a reference to this client handle's [`Options`] configuration.
    pub fn config(&self) -> &Options {
        &self.options
    }

    /// Returns a reference to the underlying [`Transport`].
    pub fn transport(&self) -> &Arc<dyn Transport> {
        &self.transport
    }

    /// Returns `true` if this client handle (or its root transport owner) has been closed.
    pub fn is_closed(&self) -> bool {
        self.local_closed.load(Ordering::Acquire) || self.root_closed.load(Ordering::Acquire)
    }

    /// Closes transport resources on the root client and clears cached session pins.
    ///
    /// Calling `close()` on a scoped clone created by `with_*` marks only that scoped clone
    /// closed and does NOT tear down the shared transport pool (`CLIENT_CONTRACT.md` §9.1).
    pub async fn close(&self) -> Result<()> {
        if !self.owns_transport {
            self.local_closed.store(true, Ordering::Release);
            return Ok(());
        }
        if self.root_closed.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        self.base_transport.close().await
    }

    /// Checks server reachability (`GET /ping`, or authenticated `GET /` when credentials are set)
    /// and returns a structured [`PingResult`].
    pub async fn ping(&self) -> Result<PingResult> {
        self.ensure_open()?;
        self.transport.ping(self.options.query_timeout).await
    }

    /// Executes `SELECT version()` and returns the CoordinatorDB server version string.
    pub async fn version(&self) -> Result<String> {
        self.query_with(
            "SELECT version()",
            RequestOptions::default().read_only(true),
        )
        .await?
        .scalar::<String>()
        .await
    }

    // -------------------------------------------------------------------------
    // Immutable Scoped Modifiers (`CLIENT_CONTRACT.md` §9.1)
    // -------------------------------------------------------------------------

    fn scoped_clone(&self, opts: Options) -> Self {
        let transport = HookedTransport::wrap(
            Arc::clone(&self.base_transport),
            Arc::from(opts.hooks.clone()),
            self.default_endpoint.to_string(),
            &opts.path_prefix,
            opts.auth.is_configured(),
        );
        Self {
            base_transport: Arc::clone(&self.base_transport),
            transport,
            options: Arc::new(opts),
            default_endpoint: Arc::clone(&self.default_endpoint),
            owns_transport: false,
            root_closed: Arc::clone(&self.root_closed),
            local_closed: Arc::new(AtomicBool::new(self.is_closed())),
        }
    }

    /// Returns a new immutable [`Client`] scoped to `database`, sharing the same connection pool.
    pub fn with_database(&self, database: impl Into<String>) -> Self {
        let mut opts = (*self.options).clone();
        opts.database = database.into();
        self.scoped_clone(opts)
    }

    /// Returns a new immutable [`Client`] with read-only mode toggled, sharing the same connection pool.
    pub fn with_read_only(&self, read_only: bool) -> Self {
        let mut opts = (*self.options).clone();
        opts.read_only = read_only;
        self.scoped_clone(opts)
    }

    /// Returns a new immutable [`Client`] with per-request query timeout overridden, sharing the same connection pool.
    pub fn with_timeout(&self, timeout: Duration) -> Self {
        let mut opts = (*self.options).clone();
        opts.query_timeout = if timeout.is_zero() {
            None
        } else {
            Some(timeout)
        };
        self.scoped_clone(opts)
    }

    /// Returns a new immutable [`Client`] with additional/overridden headers merged case-insensitively,
    /// sharing the same connection pool without mutating the parent client.
    pub fn with_headers(
        &self,
        headers: impl IntoIterator<Item = (impl Into<String>, impl Into<String>)>,
    ) -> Self {
        let mut opts = (*self.options).clone();
        let mut extra = BTreeMap::new();
        for (k, v) in headers {
            extra.insert(k.into(), v.into());
        }
        opts.headers = merge_headers_case_insensitive([&opts.headers, &extra]);
        self.scoped_clone(opts)
    }

    /// Returns a new immutable [`Client`] with a single header added/overridden case-insensitively,
    /// sharing the same connection pool without mutating the parent client.
    pub fn with_header(&self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.with_headers([(name, value)])
    }

    /// Returns a new immutable [`Client`] with lifecycle observability [`Hooks`] appended,
    /// sharing the same connection pool without mutating the parent client.
    pub fn with_hook(&self, hooks: Hooks) -> Self {
        let mut opts = (*self.options).clone();
        opts.hooks.push(hooks);
        self.scoped_clone(opts)
    }

    /// Returns a new immutable [`Client`] with lossless raw binary string decoding toggled,
    /// sharing the same connection pool without needing per-call [`RequestOptions`].
    pub fn with_raw_strings(&self, raw_strings: bool) -> Self {
        let mut opts = (*self.options).clone();
        opts.raw_strings = raw_strings;
        self.scoped_clone(opts)
    }

    /// Returns a new immutable [`Client`] with a per-query CoordinatorDB `SETTINGS` entry added/overridden
    /// (`&<name>=<val>` on `GET /`, `POST /`, and streaming `INSERT`; never on `session_close=1`),
    /// sharing the same connection pool and inheriting into [`Session`] and [`Tx`].
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use coordinatordb::Client;
    ///
    /// # async fn example(db: &Client) -> coordinatordb::Result<()> {
    /// let tuned = db
    ///     .with_setting("max_workers", 4)
    ///     .with_setting("async_insert", true)
    ///     .with_setting("wait_for_async_insert", true);
    /// let n: u64 = tuned.query("SELECT 1").await?.scalar().await?;
    /// assert_eq!(n, 1);
    /// # Ok(())
    /// # }
    /// ```
    pub fn with_setting(&self, name: impl Into<String>, value: impl Into<SettingValue>) -> Self {
        let mut opts = (*self.options).clone();
        opts.settings
            .insert(name.into(), value.into().into_string());
        self.scoped_clone(opts)
    }

    /// Returns a new immutable [`Client`] with multiple per-query CoordinatorDB `SETTINGS` entries
    /// merged/overridden, sharing the same connection pool and inheriting into [`Session`] and [`Tx`].
    pub fn with_settings<K, V>(&self, settings: impl IntoIterator<Item = (K, V)>) -> Self
    where
        K: Into<String>,
        V: Into<SettingValue>,
    {
        let mut opts = (*self.options).clone();
        for (k, v) in settings {
            opts.settings.insert(k.into(), v.into().into_string());
        }
        self.scoped_clone(opts)
    }

    /// Returns a new immutable [`Client`] with optional HTTP response gzip compression toggled
    /// (`Accept-Encoding: gzip` + O(1) streaming decompression), sharing the same connection pool.
    ///
    /// Requires the `gzip` Cargo feature (enabled by default); if built with
    /// `--no-default-features`, enabling compression returns [`Error::InvalidConfig`] at request
    /// time.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use coordinatordb::Client;
    ///
    /// # async fn example(db: &Client) -> coordinatordb::Result<()> {
    /// let compressed = db.with_compression(true);
    /// let rows = compressed.query("SELECT * FROM events LIMIT 100").await?.all().await?;
    /// println!("fetched {} rows", rows.len());
    /// # Ok(())
    /// # }
    /// ```
    pub fn with_compression(&self, compression: bool) -> Self {
        let mut opts = (*self.options).clone();
        opts.compression = compression;
        self.scoped_clone(opts)
    }

    /// Returns a new immutable [`Client`] with a default query correlation ID
    /// (`X-CoordinatorDB-Query-Id`) attached, sharing the same connection pool and inheriting into
    /// [`Session`] and [`Tx`].
    ///
    /// The server-echoed or sent ID is surfaced on [`ResponseMeta::query_id`] and lifecycle
    /// [`Hooks`]. Per-request [`RequestOptions::with_query_id`] overrides this default.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use coordinatordb::Client;
    ///
    /// # async fn example(db: &Client) -> coordinatordb::Result<()> {
    /// let traced = db.with_query_id("req-trace-42");
    /// let res = traced.query("SELECT 1").await?;
    /// assert_eq!(res.meta().query_id.as_deref(), Some("req-trace-42"));
    /// # Ok(())
    /// # }
    /// ```
    pub fn with_query_id(&self, query_id: impl Into<String>) -> Self {
        let mut opts = (*self.options).clone();
        opts.query_id = Some(query_id.into());
        self.scoped_clone(opts)
    }

    // -------------------------------------------------------------------------
    // Direct Execution Operations (`CLIENT_CONTRACT.md` §9.2)
    // -------------------------------------------------------------------------

    /// Executes a result-producing SQL query and returns an O(1)-memory streaming [`QueryResult`].
    pub async fn query(&self, sql: &str) -> Result<QueryResult> {
        self.query_with(sql, RequestOptions::default()).await
    }

    /// Executes a result-producing SQL query with [`RequestOptions`] and returns a streaming [`QueryResult`].
    pub async fn query_with(&self, sql: &str, opts: RequestOptions) -> Result<QueryResult> {
        self.ensure_open()?;
        let start = Instant::now();
        let bound_sql = bind_positional_args(sql, &opts.args)?;
        let prepared = prepare_for_tsv_with_types(&bound_sql);
        let resp = self.send_execute(prepared, &opts).await?;
        let meta = ResponseMeta {
            endpoint: resp.endpoint,
            duration: start.elapsed(),
            http_status: resp.status,
            in_transaction: resp.in_transaction,
            query_id: resp.query_id,
        };
        let raw_strings = opts.raw_strings.unwrap_or(self.options.raw_strings);
        QueryResult::from_stream(resp.body, &resp.content_type, meta, raw_strings, None).await
    }

    /// Executes a result-producing SQL query and deserializes all rows into `Vec<T>` via `serde`.
    ///
    /// For per-request parameters, timeouts, or settings, use [`Client::query_as_with`]. For
    /// streaming or zero-dependency hydration, use [`Client::query`] with [`crate::FromRow`].
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use coordinatordb::{Client, Decimal};
    /// use serde::Deserialize;
    ///
    /// #[derive(Debug, Deserialize)]
    /// struct EventStats {
    ///     kind: String,
    ///     n: u64,
    ///     total: Decimal,
    /// }
    ///
    /// # async fn example(db: &Client) -> coordinatordb::Result<()> {
    /// let stats: Vec<EventStats> = db
    ///     .with_read_only(true)
    ///     .query_as("SELECT kind, count() AS n, sum(amount) AS total FROM events GROUP BY kind")
    ///     .await?;
    /// println!("{} groups", stats.len());
    /// # Ok(())
    /// # }
    /// ```
    #[cfg(feature = "serde")]
    pub async fn query_as<T: serde::de::DeserializeOwned>(&self, sql: &str) -> Result<Vec<T>> {
        self.query(sql).await?.all_as::<T>().await
    }

    /// Executes a result-producing SQL query with [`RequestOptions`] and deserializes all rows into `Vec<T>` via `serde`.
    #[cfg(feature = "serde")]
    pub async fn query_as_with<T: serde::de::DeserializeOwned>(
        &self,
        sql: &str,
        opts: RequestOptions,
    ) -> Result<Vec<T>> {
        self.query_with(sql, opts).await?.all_as::<T>().await
    }

    /// Executes a DDL/DML SQL statement and drains the HTTP body to surface mid-stream errors.
    pub async fn exec(&self, sql: &str) -> Result<ExecResult> {
        self.exec_with(sql, RequestOptions::default()).await
    }

    /// Executes a DDL/DML SQL statement with [`RequestOptions`].
    pub async fn exec_with(&self, sql: &str, opts: RequestOptions) -> Result<ExecResult> {
        self.ensure_open()?;
        let start = Instant::now();
        let bound_sql = bind_positional_args(sql, &opts.args)?;
        let resp = self.send_execute(bound_sql, &opts).await?;
        let status = resp.status;
        let endpoint = resp.endpoint;
        let in_transaction = resp.in_transaction;
        let query_id = resp.query_id;
        drain_stream_checked(resp.body).await?;
        Ok(ExecResult::from_meta(ResponseMeta {
            endpoint,
            duration: start.elapsed(),
            http_status: status,
            in_transaction,
            query_id,
        }))
    }

    /// Inserts structured rows or raw formatted bytes/streams into `table` (quoted via `quote_identifier`).
    pub async fn insert(&self, table: &str, data: impl Into<InsertData>) -> Result<InsertResult> {
        self.insert_with(table, data, InsertOptions::default())
            .await
    }

    /// Inserts structured rows or raw formatted bytes/streams into `table` with [`InsertOptions`].
    pub async fn insert_with(
        &self,
        table: &str,
        data: impl Into<InsertData>,
        opts: InsertOptions,
    ) -> Result<InsertResult> {
        self.ensure_open()?;
        if self.options.read_only || opts.read_only.unwrap_or(false) {
            return Err(Error::InvalidConfig(
                "cannot execute insert in read-only mode".to_string(),
            ));
        }

        match data.into() {
            InsertData::Rows(rows) => {
                if rows.is_empty() {
                    return Ok(InsertResult::new(0, 0, ResponseMeta::default()));
                }
                let batch_opts = BatchOptions {
                    columns: opts.columns,
                    format: opts.format.unwrap_or(Format::SqlValues),
                    batch_size: opts.batch_size.unwrap_or(1000),
                    database: opts.database,
                    headers: opts.headers,
                    settings: opts.settings,
                    query_id: opts.query_id,
                    timeout: opts.timeout,
                };
                let mut batch = self.open_batch(table, true, batch_opts)?;
                for row in &rows {
                    batch.append(row).await?;
                }
                batch.send().await
            }
            InsertData::NamedRows(rows) => {
                if rows.is_empty() {
                    return Ok(InsertResult::new(0, 0, ResponseMeta::default()));
                }
                let columns = if opts.columns.is_empty() {
                    rows[0].keys().cloned().collect()
                } else {
                    opts.columns
                };
                let batch_opts = BatchOptions {
                    columns,
                    format: opts.format.unwrap_or(Format::SqlValues),
                    batch_size: opts.batch_size.unwrap_or(1000),
                    database: opts.database,
                    headers: opts.headers,
                    settings: opts.settings,
                    query_id: opts.query_id,
                    timeout: opts.timeout,
                };
                let mut batch = self.open_batch(table, true, batch_opts)?;
                for row in &rows {
                    batch.append_named(row).await?;
                }
                batch.send().await
            }
            InsertData::Bytes(bytes) => {
                let format = opts.format.ok_or_else(|| {
                    Error::InvalidConfig(
                        "InsertOptions::format is required when inserting raw bytes".to_string(),
                    )
                })?;
                self.insert_raw_stream(table, format, bytes_to_byte_stream(bytes), opts)
                    .await
            }
            InsertData::Stream(stream) => {
                let format = opts.format.ok_or_else(|| {
                    Error::InvalidConfig(
                        "InsertOptions::format is required when inserting a raw ByteStream"
                            .to_string(),
                    )
                })?;
                self.insert_raw_stream(table, format, stream, opts).await
            }
        }
    }

    /// Opens an O(1)-memory streaming [`Batch`] (`Format::SqlValues` default, or `Format::Tsv`),
    /// targeting either a table name (quoted via `quote_identifier`) or a full `INSERT INTO ...` statement.
    pub fn batch(&self, target: &str, opts: BatchOptions) -> Result<Batch> {
        self.open_batch(target, false, opts)
    }

    /// Executes `sql` in any supported CoordinatorDB output [`Format`] and returns a streaming [`ExportResult`].
    pub async fn export(&self, sql: &str, format: Format) -> Result<ExportResult> {
        self.export_with(sql, format, RequestOptions::default())
            .await
    }

    /// Executes `sql` in any output [`Format`] with [`RequestOptions`] and returns a streaming [`ExportResult`].
    pub async fn export_with(
        &self,
        sql: &str,
        format: Format,
        opts: RequestOptions,
    ) -> Result<ExportResult> {
        self.ensure_open()?;
        if !format.is_output() {
            return Err(Error::InvalidConfig(format!(
                "format {} is not an output format",
                format.as_str()
            )));
        }
        let start = Instant::now();
        let bound_sql = bind_positional_args(sql, &opts.args)?;
        let prepared = prepare_for_format(&bound_sql, format);
        let resp = self.send_execute(prepared, &opts).await?;
        let meta = ResponseMeta {
            endpoint: resp.endpoint,
            duration: start.elapsed(),
            http_status: resp.status,
            in_transaction: resp.in_transaction,
            query_id: resp.query_id,
        };
        Ok(ExportResult::new(resp.body, resp.content_type, meta, None))
    }

    // -------------------------------------------------------------------------
    // Stateful Sessions & MVCC Transactions (`CLIENT_CONTRACT.md` §9.5)
    // -------------------------------------------------------------------------

    /// Opens a manual stateful HTTP [`Session`] (caller owns `session.close().await`).
    pub fn open_session(&self, opts: SessionOptions) -> Result<Session> {
        self.ensure_open()?;
        Session::new(
            Arc::clone(&self.transport),
            self.options.database.clone(),
            self.options.session_timeout_secs,
            self.options.read_only,
            self.options.raw_strings,
            self.options.compression,
            self.options.query_timeout,
            &self.options.headers,
            &self.options.settings,
            self.options.query_id.clone(),
            opts,
        )
    }

    /// Runs a scoped closure inside a stateful HTTP [`Session`], ALWAYS closing the session
    /// (`session_close=1`) upon return, error, or panic (`CLIENT_CONTRACT.md` §9.5).
    pub async fn session<F, Fut, T>(&self, opts: SessionOptions, f: F) -> Result<T>
    where
        F: FnOnce(Session) -> Fut,
        Fut: Future<Output = Result<T>>,
    {
        let sess = self.open_session(opts)?;
        let mut guard = ScopedSessionGuard {
            session: sess.clone(),
            armed: true,
        };
        let res = f(sess.clone()).await;
        guard.armed = false;
        let close_res = sess.close().await;
        match res {
            Ok(val) => {
                close_res?;
                Ok(val)
            }
            Err(err) => Err(err),
        }
    }

    /// Opens a manual interactive MVCC [`Tx`] (caller owns `tx.commit().await` / `tx.rollback().await`).
    pub async fn begin_transaction(&self, mut opts: TxOptions) -> Result<Tx> {
        if self.options.read_only {
            opts.read_only = true;
        }
        let session = self.open_session(SessionOptions {
            database: None,
            timeout_secs: opts.session_timeout_secs,
            headers: opts.headers.clone(),
        })?;
        Tx::begin(session, true, opts).await
    }

    /// Runs an interactive MVCC transaction closure with automatic `COMMIT` / `ROLLBACK`,
    /// owned session cleanup, and optional `max_retries` on `TRANSACTION_CONFLICT` (`1110`).
    pub async fn transaction<F, Fut, T>(&self, mut opts: TxOptions, f: F) -> Result<T>
    where
        F: FnMut(Tx) -> Fut,
        Fut: Future<Output = Result<T>>,
    {
        if self.options.read_only {
            opts.read_only = true;
        }
        let session = self.open_session(SessionOptions {
            database: None,
            timeout_secs: opts.session_timeout_secs,
            headers: opts.headers.clone(),
        })?;
        run_tx_on_session(session, true, opts, f).await
    }

    // -------------------------------------------------------------------------
    // Internal Helpers
    // -------------------------------------------------------------------------

    fn ensure_open(&self) -> Result<()> {
        if self.is_closed() {
            return Err(Error::Closed);
        }
        Ok(())
    }

    async fn insert_raw_stream(
        &self,
        table: &str,
        format: Format,
        body: ByteStream,
        opts: InsertOptions,
    ) -> Result<InsertResult> {
        let start = Instant::now();
        let insert_sql = build_table_insert_sql(table, &opts.columns)?;
        let query = normalize_batch_insert_sql(&insert_sql, format)?;
        let encoded_params = encode_params(&opts.params)?;
        let settings = merge_settings(&self.options.settings, &opts.settings)?;
        let query_id = opts.query_id.or_else(|| self.options.query_id.clone());
        if let Some(qid) = query_id.as_deref() {
            validate_query_id(qid)?;
        }
        let headers = merge_headers_case_insensitive([&self.options.headers, &opts.headers]);
        let req = InsertRequest {
            database: opts
                .database
                .unwrap_or_else(|| self.options.database.clone()),
            query,
            params: encoded_params,
            session: None,
            timeout: opts.timeout.or(self.options.query_timeout),
            headers,
            settings,
            query_id,
            body,
        };
        let resp = self.transport.insert(req).await?;
        let meta = ResponseMeta {
            endpoint: resp.endpoint,
            duration: start.elapsed(),
            http_status: resp.status,
            in_transaction: resp.in_transaction,
            query_id: resp.query_id,
        };
        Ok(InsertResult::new(0, 1, meta))
    }

    fn open_batch(&self, target: &str, force_table: bool, mut opts: BatchOptions) -> Result<Batch> {
        self.ensure_open()?;
        if self.options.read_only {
            return Err(Error::InvalidConfig(
                "cannot open batch on a read-only client".to_string(),
            ));
        }
        let settings = merge_settings(&self.options.settings, &opts.settings)?;
        let query_id = opts
            .query_id
            .take()
            .or_else(|| self.options.query_id.clone());
        if let Some(qid) = query_id.as_deref() {
            validate_query_id(qid)?;
        }
        let db = opts
            .database
            .clone()
            .unwrap_or_else(|| self.options.database.clone());
        let headers = merge_headers_case_insensitive([&self.options.headers, &opts.headers]);
        if opts.timeout.is_none() {
            opts.timeout = self.options.query_timeout;
        }
        Batch::new(
            Arc::clone(&self.transport),
            db,
            target,
            force_table,
            opts,
            headers,
            settings,
            query_id,
            None,
            None,
            None,
            None,
        )
    }

    async fn send_execute(
        &self,
        sql: String,
        opts: &RequestOptions,
    ) -> Result<crate::transport::TransportResponse> {
        let encoded_params = encode_params(&opts.params)?;
        let settings = merge_settings(&self.options.settings, &opts.settings)?;
        let query_id = opts
            .query_id
            .clone()
            .or_else(|| self.options.query_id.clone());
        if let Some(qid) = query_id.as_deref() {
            validate_query_id(qid)?;
        }
        let read_only = self.options.read_only || opts.read_only.unwrap_or(false);
        let headers = merge_headers_case_insensitive([&self.options.headers, &opts.headers]);
        let req = TransportRequest {
            database: opts
                .database
                .clone()
                .unwrap_or_else(|| self.options.database.clone()),
            sql,
            params: encoded_params,
            read_only,
            session: None,
            timeout: opts.timeout.or(self.options.query_timeout),
            headers,
            settings,
            compression: self.options.compression,
            query_id,
        };
        self.transport.execute(req).await
    }
}

struct ScopedSessionGuard {
    session: Session,
    armed: bool,
}

impl Drop for ScopedSessionGuard {
    fn drop(&mut self) {
        if self.armed && !self.session.is_closed() {
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                let sess = self.session.clone();
                handle.spawn(async move {
                    let _ = sess.close().await;
                });
            }
        }
    }
}
