//! High-level async [`Client`] for CoordinatorDB.

use std::sync::Arc;
use std::time::Duration;

use crate::batch::Batch;
use crate::error::{Error, Result};
use crate::format::Format;
use crate::options::{parse_dsn, BatchOptions, Options, QueryOptions, SessionOptions, TxOptions};
use crate::rows::{drain_stream_checked, ExportStream, FromValue, Row, Rows};
use crate::session::{encode_params, Session};
use crate::sql::{
    bind_positional_args, normalize_batch_insert_sql, prepare_for_format,
    prepare_for_tsv_with_types,
};
use crate::transport::{InsertRequest, PingResult, RetryTransport, Transport, TransportRequest};
use crate::transport_http::HttpTransport;
use crate::tsv::ByteStream;
use crate::tx::{run_tx_on_session, Tx};

/// High-level async CoordinatorDB client.
///
/// Cheaply cloneable (`Arc`-backed) and `Send + Sync` for concurrent use across Tokio tasks.
#[derive(Debug, Clone)]
pub struct Client {
    transport: Arc<dyn Transport>,
    options: Arc<Options>,
}

impl Client {
    /// Opens a CoordinatorDB client from explicit [`Options`].
    pub fn open(options: Options) -> Result<Self> {
        let http = HttpTransport::new(&options)?;
        let base: Arc<dyn Transport> = Arc::new(http);
        let transport = if options.retry.max_retries > 0 {
            Arc::new(RetryTransport::new(base, options.retry.clone())) as Arc<dyn Transport>
        } else {
            base
        };
        Ok(Self {
            transport,
            options: Arc::new(options),
        })
    }

    /// Opens a CoordinatorDB client from a canonical DSN string
    /// (`coordinatordb://...`, `http://...`, `https://...`, `coordinatordb+http://...`, `coordinatordb+https://...`).
    pub fn open_dsn(dsn: &str) -> Result<Self> {
        let opts = parse_dsn(dsn)?;
        Self::open(opts)
    }

    /// Creates a client backed by a custom or middleware-wrapped [`Transport`]
    /// (for OpenTelemetry tracing, metrics, logging, or unit-test mocks).
    pub fn with_transport(options: Options, transport: Arc<dyn Transport>) -> Result<Self> {
        let _ = options.resolve_endpoints()?;
        let transport = if options.retry.max_retries > 0 {
            Arc::new(RetryTransport::new(transport, options.retry.clone())) as Arc<dyn Transport>
        } else {
            transport
        };
        Ok(Self {
            transport,
            options: Arc::new(options),
        })
    }

    /// Returns a reference to the client's [`Options`].
    pub fn options(&self) -> &Options {
        &self.options
    }

    /// Checks server reachability (`GET /ping`, or authenticated `GET /` when credentials are set).
    pub async fn ping(&self) -> Result<PingResult> {
        self.ping_with_timeout(None).await
    }

    /// Checks server reachability with an optional explicit timeout.
    pub async fn ping_with_timeout(&self, timeout: Option<Duration>) -> Result<PingResult> {
        self.transport.ping(timeout).await
    }

    /// Queries `SELECT version()` and returns the CoordinatorDB server version string.
    pub async fn server_version(&self) -> Result<String> {
        self.query_scalar_with::<String>(
            "SELECT version()",
            QueryOptions::default().read_only(true),
        )
        .await
    }

    /// Executes a SQL statement (DDL/DML) and drains the response body, propagating mid-stream errors (`H-1`).
    pub async fn exec(&self, sql: &str) -> Result<()> {
        self.exec_with(sql, QueryOptions::default()).await
    }

    /// Executes a SQL statement with [`QueryOptions`].
    pub async fn exec_with(&self, sql: &str, opts: QueryOptions) -> Result<()> {
        let bound_sql = bind_positional_args(sql, &opts.args)?;
        let resp = self.send_execute(bound_sql, &opts).await?;
        drain_stream_checked(resp.body).await
    }

    /// Executes a query and returns an O(1)-memory streaming [`Rows`] cursor.
    pub async fn query(&self, sql: &str) -> Result<Rows> {
        self.query_with(sql, QueryOptions::default()).await
    }

    /// Executes a query with [`QueryOptions`] and returns a streaming [`Rows`] cursor.
    pub async fn query_with(&self, sql: &str, opts: QueryOptions) -> Result<Rows> {
        let bound_sql = bind_positional_args(sql, &opts.args)?;
        let prepared = prepare_for_tsv_with_types(&bound_sql);
        let resp = self.send_execute(prepared, &opts).await?;
        Rows::from_stream(resp.body, &resp.content_type, opts.raw_strings, None).await
    }

    /// Executes a query and collects all decoded [`Row`]s.
    pub async fn query_all(&self, sql: &str) -> Result<Vec<Row>> {
        self.query_all_with(sql, QueryOptions::default()).await
    }

    /// Executes a query with [`QueryOptions`] and collects all decoded [`Row`]s.
    pub async fn query_all_with(&self, sql: &str, opts: QueryOptions) -> Result<Vec<Row>> {
        let rows = self.query_with(sql, opts).await?;
        rows.collect_all().await
    }

    /// Executes a query and returns column 0 of the first row.
    pub async fn query_scalar<T: FromValue>(&self, sql: &str) -> Result<T> {
        self.query_scalar_with(sql, QueryOptions::default()).await
    }

    /// Executes a query with [`QueryOptions`] and returns column 0 of the first row.
    pub async fn query_scalar_with<T: FromValue>(
        &self,
        sql: &str,
        opts: QueryOptions,
    ) -> Result<T> {
        let mut rows = self.query_with(sql, opts).await?;
        let first = rows.next_row().await?;
        rows.close().await;
        match first {
            Some(row) => row.get::<T>(0),
            None => Err(Error::Decode("query returned no rows".to_string())),
        }
    }

    /// Creates an O(1)-memory streaming [`Batch`] (`Format::SqlValues` default, or `Format::Tsv`).
    pub fn prepare_batch(&self, insert_sql: &str, opts: BatchOptions) -> Result<Batch> {
        if self.options.read_only {
            return Err(Error::InvalidConfig(
                "cannot prepare_batch on a read-only client".to_string(),
            ));
        }
        let db = opts
            .database
            .clone()
            .unwrap_or_else(|| self.options.database.clone());
        let headers = opts.headers.clone();
        Batch::new(
            Arc::clone(&self.transport),
            db,
            insert_sql,
            opts,
            headers,
            None,
            None,
            None,
            None,
        )
    }

    /// Exports query results in any of the 22 CoordinatorDB output formats as a streaming [`ExportStream`].
    pub async fn export_stream(
        &self,
        sql: &str,
        format: Format,
        opts: QueryOptions,
    ) -> Result<ExportStream> {
        if !format.is_output() {
            return Err(Error::InvalidConfig(format!(
                "format {} is not an output format",
                format.as_str()
            )));
        }
        let bound_sql = bind_positional_args(sql, &opts.args)?;
        let prepared = prepare_for_format(&bound_sql, format);
        let resp = self.send_execute(prepared, &opts).await?;
        Ok(ExportStream::new(resp.body, resp.content_type, None))
    }

    /// Exports query results in any output format and collects the bytes into a `Vec<u8>`.
    pub async fn export_bytes(
        &self,
        sql: &str,
        format: Format,
        opts: QueryOptions,
    ) -> Result<Vec<u8>> {
        let stream = self.export_stream(sql, format, opts).await?;
        stream.collect_bytes().await
    }

    /// Streams raw formatted bytes into `INSERT ... FORMAT <format>` (Parquet, Arrow, CSV, JSON Lines, TSV, etc.).
    pub async fn insert_stream(
        &self,
        insert_sql: &str,
        format: Format,
        body: ByteStream,
        opts: QueryOptions,
    ) -> Result<()> {
        if self.options.read_only || opts.read_only.unwrap_or(false) {
            return Err(Error::InvalidConfig(
                "cannot execute insert_stream in read-only mode".to_string(),
            ));
        }
        let query = normalize_batch_insert_sql(insert_sql, format)?;
        let encoded_params = encode_params(&opts.params)?;
        let req = InsertRequest {
            database: opts
                .database
                .unwrap_or_else(|| self.options.database.clone()),
            query,
            params: encoded_params,
            session: None,
            timeout: opts.timeout,
            headers: opts.headers,
            body,
        };
        let _ = self.transport.insert(req).await?;
        Ok(())
    }

    /// Opens a stateful HTTP [`Session`] (`USE`, `SET`, `CREATE TEMPORARY TABLE`, `PREPARE`/`EXECUTE`, transactions).
    pub fn new_session(&self, opts: SessionOptions) -> Result<Session> {
        Session::new(
            Arc::clone(&self.transport),
            self.options.database.clone(),
            self.options.session_timeout_secs,
            self.options.read_only,
            opts,
        )
    }

    /// Starts an interactive MVCC transaction (`Tx`) backed by a dedicated owned session.
    pub async fn begin_tx(&self, mut opts: TxOptions) -> Result<Tx> {
        if self.options.read_only {
            opts.read_only = true;
        }
        let session = self.new_session(SessionOptions {
            database: None,
            timeout_secs: opts.session_timeout_secs,
            headers: opts.headers.clone(),
        })?;
        Tx::begin(session, true, opts).await
    }

    /// Runs an interactive MVCC transaction closure with automatic `COMMIT` / `ROLLBACK`,
    /// session cleanup, and optional `max_retries` on `TRANSACTION_CONFLICT` (`1110`).
    pub async fn tx<F, Fut, T>(&self, mut opts: TxOptions, f: F) -> Result<T>
    where
        F: FnMut(Tx) -> Fut,
        Fut: std::future::Future<Output = Result<T>>,
    {
        if self.options.read_only {
            opts.read_only = true;
        }
        let session = self.new_session(SessionOptions {
            database: None,
            timeout_secs: opts.session_timeout_secs,
            headers: opts.headers.clone(),
        })?;
        run_tx_on_session(session, true, opts, f).await
    }

    /// Closes transport resources and clears cached session pins.
    pub async fn close(&self) -> Result<()> {
        self.transport.close().await
    }

    async fn send_execute(
        &self,
        sql: String,
        opts: &QueryOptions,
    ) -> Result<crate::transport::TransportResponse> {
        let encoded_params = encode_params(&opts.params)?;
        let read_only = self.options.read_only || opts.read_only.unwrap_or(false);
        let req = TransportRequest {
            database: opts
                .database
                .clone()
                .unwrap_or_else(|| self.options.database.clone()),
            sql,
            params: encoded_params,
            read_only,
            session: None,
            timeout: opts.timeout,
            headers: opts.headers.clone(),
        };
        self.transport.execute(req).await
    }
}
