//! Stateful HTTP sessions (`Session`) with UUIDv4 `session_id`, `session_check=1`,
//! `X-CoordinatorDB-In-Transaction` tracking, active streaming guard (`Error::SessionBusy`),
//! and safe stream teardown before `session_close=1`.

use std::collections::BTreeMap;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use bytes::Bytes;
use futures_core::Stream;

use crate::batch::{Batch, BatchAbortSlot};
use crate::error::{Error, Result};
use crate::format::Format;
use crate::options::{
    merge_headers_case_insensitive, BatchOptions, QueryOptions, SessionOptions, TxOptions,
};
use crate::rows::{drain_stream_checked, ExportStream, FromValue, OnCloseHook, Row, Rows};
use crate::sql::{
    bind_positional_args, format_http_param, normalize_batch_insert_sql, parse_use_database,
    prepare_for_format, prepare_for_tsv_with_types, quote_identifier,
};
use crate::transport::{InsertRequest, SessionParams, Transport, TransportRequest};
use crate::tsv::ByteStream;
use crate::tx::Tx;
use crate::types::Uuid;

/// Shared abortable stream slot so `Session::close()` can drop an open streaming HTTP response
/// OR abort an in-flight streaming [`Batch`] immediately BEFORE sending `session_close=1` (`H-3`).
type SharedStreamSlot = Arc<Mutex<Option<ByteStream>>>;

struct ActiveResource {
    stream: SharedStreamSlot,
    batch_abort: BatchAbortSlot,
}

impl ActiveResource {
    fn abort(&self) {
        let _ = self.stream.lock().unwrap().take();
        if let Some(handle) = self.batch_abort.lock().unwrap().take() {
            handle.abort();
        }
    }
}

struct AbortableByteStream {
    slot: SharedStreamSlot,
}

impl Stream for AbortableByteStream {
    type Item = Result<Bytes>;
    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let mut guard = self.slot.lock().unwrap();
        match guard.as_mut() {
            Some(inner) => inner.as_mut().poll_next(cx),
            None => Poll::Ready(None),
        }
    }
}

struct SessionInner {
    transport: Arc<dyn Transport>,
    session_id: String,
    timeout_secs: u64,
    default_read_only: bool,
    session_headers: BTreeMap<String, String>,
    database: Mutex<String>,
    started: AtomicBool,
    closed: AtomicBool,
    in_transaction: AtomicBool,
    active_stream: Mutex<Option<Arc<ActiveResource>>>,
}

impl std::fmt::Debug for SessionInner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SessionInner")
            .field("session_id", &self.session_id)
            .field("timeout_secs", &self.timeout_secs)
            .field("started", &self.started.load(Ordering::Relaxed))
            .field("closed", &self.closed.load(Ordering::Relaxed))
            .field(
                "in_transaction",
                &self.in_transaction.load(Ordering::Relaxed),
            )
            .finish()
    }
}

impl SessionInner {
    fn acquire_active_resource(self: &Arc<Self>) -> Result<(Arc<ActiveResource>, OnCloseHook)> {
        if self.closed.load(Ordering::Acquire) {
            return Err(Error::SessionClosed);
        }
        let mut active = self.active_stream.lock().unwrap();
        if active.is_some() {
            return Err(Error::SessionBusy);
        }
        let res = Arc::new(ActiveResource {
            stream: Arc::new(Mutex::new(None)),
            batch_abort: Arc::new(Mutex::new(None)),
        });
        *active = Some(Arc::clone(&res));
        let weak = Arc::downgrade(self);
        let res_for_hook = Arc::clone(&res);
        let hook: OnCloseHook = Arc::new(move || {
            res_for_hook.abort();
            if let Some(inner) = weak.upgrade() {
                let mut g = inner.active_stream.lock().unwrap();
                if g.as_ref().is_some_and(|s| Arc::ptr_eq(s, &res_for_hook)) {
                    *g = None;
                }
            }
        });
        Ok((res, hook))
    }

    fn acquire_stream_slot(self: &Arc<Self>) -> Result<(SharedStreamSlot, OnCloseHook)> {
        let (res, hook) = self.acquire_active_resource()?;
        Ok((Arc::clone(&res.stream), hook))
    }

    fn ensure_not_busy_or_closed(&self) -> Result<()> {
        if self.closed.load(Ordering::Acquire) {
            return Err(Error::SessionClosed);
        }
        if self.active_stream.lock().unwrap().is_some() {
            return Err(Error::SessionBusy);
        }
        Ok(())
    }

    fn abort_active_stream(&self) {
        if let Some(res) = self.active_stream.lock().unwrap().take() {
            res.abort();
        }
    }

    fn session_params(&self) -> SessionParams {
        SessionParams {
            session_id: self.session_id.clone(),
            timeout_secs: self.timeout_secs,
            check: self.started.load(Ordering::Acquire),
        }
    }

    fn update_state(&self, in_tx: Option<bool>, ok: bool) {
        if ok || in_tx.is_some() {
            self.started.store(true, Ordering::Release);
        }
        if let Some(flag) = in_tx {
            self.in_transaction.store(flag, Ordering::Release);
        }
    }
}

/// Stateful CoordinatorDB HTTP session (`USE`, `SET`, `CREATE TEMPORARY TABLE`, `PREPARE`/`EXECUTE`,
/// and interactive MVCC transactions).
#[derive(Debug, Clone)]
pub struct Session {
    inner: Arc<SessionInner>,
}

impl Session {
    pub(crate) fn new(
        transport: Arc<dyn Transport>,
        default_database: String,
        default_timeout_secs: u64,
        default_read_only: bool,
        opts: SessionOptions,
    ) -> Result<Self> {
        let timeout_secs = opts.timeout_secs.unwrap_or(default_timeout_secs);
        if timeout_secs == 0 {
            return Err(Error::InvalidConfig(
                "session timeout_secs must be > 0".to_string(),
            ));
        }
        let database = opts.database.unwrap_or(default_database);
        Ok(Self {
            inner: Arc::new(SessionInner {
                transport,
                session_id: Uuid::new_v4().to_string(),
                timeout_secs,
                default_read_only,
                session_headers: opts.headers,
                database: Mutex::new(database),
                started: AtomicBool::new(false),
                closed: AtomicBool::new(false),
                in_transaction: AtomicBool::new(false),
                active_stream: Mutex::new(None),
            }),
        })
    }

    /// Returns the server-side `session_id` (UUIDv4).
    pub fn session_id(&self) -> &str {
        &self.inner.session_id
    }

    /// Returns the last known `X-CoordinatorDB-In-Transaction` state.
    pub fn in_transaction(&self) -> bool {
        self.inner.in_transaction.load(Ordering::Acquire)
    }

    /// Returns `true` if the session has been closed.
    pub fn is_closed(&self) -> bool {
        self.inner.closed.load(Ordering::Acquire)
    }

    /// Executes a SQL statement (DDL/DML/`USE`/`SET`/`BEGIN`/`COMMIT`) and verifies the full response body.
    pub async fn exec(&self, sql: &str) -> Result<()> {
        self.exec_with(sql, QueryOptions::default()).await
    }

    /// Executes a SQL statement with [`QueryOptions`], propagating any mid-stream HTTP body errors (`H-1`).
    pub async fn exec_with(&self, sql: &str, opts: QueryOptions) -> Result<()> {
        self.inner.ensure_not_busy_or_closed()?;
        let bound_sql = bind_positional_args(sql, &opts.args)?;
        let use_db = parse_use_database(&bound_sql);
        let final_sql = match &use_db {
            Some(db) => format!("USE {}", quote_identifier(db)),
            None => bound_sql,
        };
        let resp = self.send_execute(final_sql, &opts, false).await?;
        let drain_res = drain_stream_checked(resp.body).await;
        if drain_res.is_ok() {
            if let Some(db) = use_db {
                *self.inner.database.lock().unwrap() = db;
            }
        }
        drain_res
    }

    /// Executes a query and returns an O(1)-memory streaming [`Rows`] cursor.
    pub async fn query(&self, sql: &str) -> Result<Rows> {
        self.query_with(sql, QueryOptions::default()).await
    }

    /// Executes a query with [`QueryOptions`] and returns a streaming [`Rows`] cursor.
    pub async fn query_with(&self, sql: &str, opts: QueryOptions) -> Result<Rows> {
        let (slot, hook) = self.inner.acquire_stream_slot()?;
        let bound_sql = match bind_positional_args(sql, &opts.args) {
            Ok(s) => s,
            Err(e) => {
                hook();
                return Err(e);
            }
        };
        let prepared = prepare_for_tsv_with_types(&bound_sql);
        let resp = match self.send_execute(prepared, &opts, true).await {
            Ok(r) => r,
            Err(e) => {
                hook();
                return Err(e);
            }
        };
        *slot.lock().unwrap() = Some(resp.body);
        let abortable: ByteStream = Box::pin(AbortableByteStream { slot });
        Rows::from_stream(abortable, &resp.content_type, opts.raw_strings, Some(hook)).await
    }

    /// Executes a query and collects all rows into memory.
    pub async fn query_all(&self, sql: &str) -> Result<Vec<Row>> {
        self.query_all_with(sql, QueryOptions::default()).await
    }

    /// Executes a query with [`QueryOptions`] and collects all rows.
    pub async fn query_all_with(&self, sql: &str, opts: QueryOptions) -> Result<Vec<Row>> {
        let rows = self.query_with(sql, opts).await?;
        rows.collect_all().await
    }

    /// Executes a query and extracts the first column of the first row.
    pub async fn query_scalar<T: FromValue>(&self, sql: &str) -> Result<T> {
        self.query_scalar_with(sql, QueryOptions::default()).await
    }

    /// Executes a query with [`QueryOptions`] and extracts the first column of the first row.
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
        let (slot, hook) = self.inner.acquire_stream_slot()?;
        let bound_sql = match bind_positional_args(sql, &opts.args) {
            Ok(s) => s,
            Err(e) => {
                hook();
                return Err(e);
            }
        };
        let prepared = prepare_for_format(&bound_sql, format);
        let resp = match self.send_execute(prepared, &opts, true).await {
            Ok(r) => r,
            Err(e) => {
                hook();
                return Err(e);
            }
        };
        *slot.lock().unwrap() = Some(resp.body);
        let abortable: ByteStream = Box::pin(AbortableByteStream { slot });
        Ok(ExportStream::new(abortable, resp.content_type, Some(hook)))
    }

    /// Streams raw bytes into `INSERT ... FORMAT <format>` within this session.
    pub async fn insert_stream(
        &self,
        insert_sql: &str,
        format: Format,
        body: ByteStream,
        opts: QueryOptions,
    ) -> Result<()> {
        let (_slot, hook) = self.inner.acquire_stream_slot()?;
        let query = match normalize_batch_insert_sql(insert_sql, format) {
            Ok(q) => q,
            Err(e) => {
                hook();
                return Err(e);
            }
        };
        let encoded_params = match encode_params(&opts.params) {
            Ok(p) => p,
            Err(e) => {
                hook();
                return Err(e);
            }
        };
        let headers = merge_headers_case_insensitive([&self.inner.session_headers, &opts.headers]);
        let db = opts
            .database
            .unwrap_or_else(|| self.inner.database.lock().unwrap().clone());
        let req = InsertRequest {
            database: db,
            query,
            params: encoded_params,
            session: Some(self.inner.session_params()),
            timeout: opts.timeout,
            headers,
            body,
        };
        let res = self.inner.transport.insert(req).await;
        hook();
        match res {
            Ok(in_tx) => {
                self.inner.update_state(in_tx, true);
                Ok(())
            }
            Err(err) => {
                if let Some(s) = err.as_server() {
                    self.inner.update_state(s.in_transaction, false);
                }
                Err(err)
            }
        }
    }

    /// Creates a streaming [`Batch`] bound to this stateful session.
    pub fn prepare_batch(&self, insert_sql: &str, opts: BatchOptions) -> Result<Batch> {
        let (res, hook) = self.inner.acquire_active_resource()?;
        let abort_slot = Arc::clone(&res.batch_abort);
        let headers = merge_headers_case_insensitive([&self.inner.session_headers, &opts.headers]);
        let db = opts
            .database
            .clone()
            .unwrap_or_else(|| self.inner.database.lock().unwrap().clone());
        let inner = Arc::clone(&self.inner);
        let on_in_tx = Arc::new(move |in_tx: Option<bool>, ok: bool| {
            inner.update_state(in_tx, ok);
        });
        match Batch::new(
            Arc::clone(&self.inner.transport),
            db,
            insert_sql,
            opts,
            headers,
            Some(self.inner.session_params()),
            Some(on_in_tx),
            Some(hook),
            Some(abort_slot),
        ) {
            Ok(batch) => Ok(batch),
            Err(err) => {
                self.inner.abort_active_stream();
                Err(err)
            }
        }
    }

    /// Starts an interactive MVCC transaction on this existing session (borrowing the session).
    pub async fn begin_tx(&self, opts: TxOptions) -> Result<Tx> {
        Tx::begin(self.clone(), false, opts).await
    }

    /// Runs an interactive transaction closure on this session, with optional `max_retries` on
    /// `TRANSACTION_CONFLICT` (`1110`, HTTP `409`).
    pub async fn tx<F, Fut, T>(&self, opts: TxOptions, f: F) -> Result<T>
    where
        F: FnMut(Tx) -> Fut,
        Fut: std::future::Future<Output = Result<T>>,
    {
        crate::tx::run_tx_on_session(self.clone(), false, opts, f).await
    }

    /// Closes any active streaming cursor and terminates the server-side session (`session_close=1`),
    /// forwarding session headers (`H-3`, `H-7`).
    pub async fn close(&self) -> Result<()> {
        if self.inner.closed.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        // Contract §3.6 (H-3): drop any active streaming response BEFORE sending session_close=1.
        self.inner.abort_active_stream();

        if !self.inner.started.load(Ordering::Acquire) {
            return Ok(());
        }
        self.inner.in_transaction.store(false, Ordering::Release);
        self.inner
            .transport
            .close_session(
                self.inner.session_id.clone(),
                self.inner.session_headers.clone(),
                None,
            )
            .await
    }

    async fn send_execute(
        &self,
        sql: String,
        opts: &QueryOptions,
        allow_get: bool,
    ) -> Result<crate::transport::TransportResponse> {
        let encoded_params = encode_params(&opts.params)?;
        let read_only = allow_get
            && opts.read_only.unwrap_or(self.inner.default_read_only)
            && crate::sql::is_read_only_query(&sql);
        let headers = merge_headers_case_insensitive([&self.inner.session_headers, &opts.headers]);
        let db = opts
            .database
            .clone()
            .unwrap_or_else(|| self.inner.database.lock().unwrap().clone());
        let req = TransportRequest {
            database: db,
            sql,
            params: encoded_params,
            read_only,
            session: Some(self.inner.session_params()),
            timeout: opts.timeout,
            headers,
        };
        match self.inner.transport.execute(req).await {
            Ok(resp) => {
                self.inner.update_state(resp.in_transaction, true);
                Ok(resp)
            }
            Err(err) => {
                if let Some(s) = err.as_server() {
                    self.inner.update_state(s.in_transaction, false);
                }
                Err(err)
            }
        }
    }
}

pub(crate) fn encode_params(
    params: &BTreeMap<String, crate::types::Value>,
) -> Result<BTreeMap<String, String>> {
    let mut out = BTreeMap::new();
    for (k, v) in params {
        if k.is_empty() {
            return Err(Error::InvalidConfig(
                "named SQL parameter key cannot be empty".to_string(),
            ));
        }
        out.insert(k.clone(), format_http_param(v)?);
    }
    Ok(out)
}
