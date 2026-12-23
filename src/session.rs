//! Stateful HTTP sessions ([`Session`]) with UUIDv4 `session_id`, `session_check=1`,
//! `X-CoordinatorDB-In-Transaction` tracking, active streaming guard (`Error::SessionBusy`),
//! cancellation-safe resource guards, safe stream teardown before `session_close=1`,
//! unified [`crate::Executor`] operations (`query`, `exec`, `insert`, `batch`, `export`),
//! nested transactions (`transaction`, `begin_transaction`), and typed session-state helpers
//! (`use_database`, `set`, `prepare`, `execute_prepared`, `deallocate`).

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures_core::Stream;

use crate::batch::{Batch, BatchAbortSlot};
use crate::error::{Error, Result};
use crate::executor::{build_table_insert_sql, bytes_to_byte_stream};
use crate::format::Format;
use crate::options::{
    merge_headers_case_insensitive, merge_settings, validate_query_id, BatchOptions, InsertData,
    InsertOptions, RequestOptions, SessionOptions, TxOptions,
};
use crate::rows::{
    drain_stream_checked, ExecResult, ExportResult, HookGuard, InsertResult, OnCloseHook,
    QueryResult,
};
use crate::sql::{
    bind_positional_args, format_http_param, format_sql_literal, normalize_batch_insert_sql,
    parse_use_database, prepare_for_format, prepare_for_tsv_with_types, quote_identifier,
};
use crate::transport::{InsertRequest, ResponseMeta, SessionParams, Transport, TransportRequest};
use crate::tsv::ByteStream;
use crate::tx::{run_tx_on_session, Tx};
use crate::types::{Uuid, Value};

#[derive(Default)]
struct AbortableStreamState {
    stream: Option<ByteStream>,
    waker: Option<Waker>,
    aborted: bool,
    aborted_notified: bool,
}

/// Shared abortable stream slot so `Session::close()` can drop an open streaming HTTP response
/// OR abort an in-flight streaming [`Batch`] immediately BEFORE sending `session_close=1` (`H-3`),
/// waking any pending reader with [`Error::SessionClosed`].
type SharedStreamSlot = Arc<Mutex<AbortableStreamState>>;

struct ActiveResource {
    stream: SharedStreamSlot,
    batch_abort: BatchAbortSlot,
}

impl ActiveResource {
    fn abort(&self, mark_session_closed: bool) {
        let (dropped_stream, waker) = {
            let mut state = self.stream.lock().unwrap_or_else(|e| e.into_inner());
            if mark_session_closed {
                state.aborted = true;
            }
            (state.stream.take(), state.waker.take())
        };
        drop(dropped_stream);
        if let Some(w) = waker {
            w.wake();
        }
        if let Some(handle) = self
            .batch_abort
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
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
        let mut state = self.slot.lock().unwrap_or_else(|e| e.into_inner());
        if state.aborted {
            state.stream = None;
            state.waker = None;
            if !state.aborted_notified {
                state.aborted_notified = true;
                return Poll::Ready(Some(Err(Error::SessionClosed)));
            }
            return Poll::Ready(None);
        }
        match state.stream.as_mut() {
            Some(inner) => match inner.as_mut().poll_next(cx) {
                Poll::Pending => {
                    state.waker = Some(cx.waker().clone());
                    Poll::Pending
                }
                Poll::Ready(item) => {
                    state.waker = None;
                    if item.is_none() {
                        state.stream = None;
                    }
                    Poll::Ready(item)
                }
            },
            None => Poll::Ready(None),
        }
    }
}

struct SessionInner {
    transport: Arc<dyn Transport>,
    session_id: String,
    timeout_secs: u64,
    default_read_only: bool,
    default_raw_strings: bool,
    default_compression: bool,
    default_query_timeout: Option<Duration>,
    default_settings: BTreeMap<String, String>,
    default_query_id: Option<String>,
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
    fn acquire_active_resource(self: &Arc<Self>) -> Result<(Arc<ActiveResource>, HookGuard)> {
        if self.closed.load(Ordering::Acquire) {
            return Err(Error::SessionClosed);
        }
        let mut active = self.active_stream.lock().unwrap_or_else(|e| e.into_inner());
        if active.is_some() {
            return Err(Error::SessionBusy);
        }
        let res = Arc::new(ActiveResource {
            stream: Arc::new(Mutex::new(AbortableStreamState::default())),
            batch_abort: Arc::new(Mutex::new(None)),
        });
        *active = Some(Arc::clone(&res));
        let weak = Arc::downgrade(self);
        let res_for_hook = Arc::clone(&res);
        let hook: OnCloseHook = Arc::new(move || {
            res_for_hook.abort(false);
            if let Some(inner) = weak.upgrade() {
                let mut g = inner
                    .active_stream
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                if g.as_ref().is_some_and(|s| Arc::ptr_eq(s, &res_for_hook)) {
                    *g = None;
                }
            }
        });
        Ok((res, HookGuard::new(Some(hook))))
    }

    fn acquire_stream_slot(self: &Arc<Self>) -> Result<(SharedStreamSlot, HookGuard)> {
        let (res, guard) = self.acquire_active_resource()?;
        Ok((Arc::clone(&res.stream), guard))
    }

    fn abort_active_stream(&self) -> bool {
        if let Some(res) = self
            .active_stream
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            res.abort(true);
            true
        } else {
            false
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
///
/// Prefer [`crate::Client::session`] for automatic `session_close=1` cleanup, or use
/// [`crate::Client::open_session`] when you need manual control over [`Session::close`].
///
/// Implements [`crate::Executor`] ([`Session::query`], [`Session::exec`], [`Session::insert`],
/// [`Session::batch`], [`Session::export`]), plus nested transactions
/// ([`Session::transaction`], [`Session::begin_transaction`]) and typed session-state & lifecycle
/// methods ([`Session::use_database`], [`Session::set`], [`Session::prepare`],
/// [`Session::execute_prepared`], [`Session::deallocate`], [`Session::id`],
/// [`Session::in_transaction`], [`Session::is_closed`], [`Session::close`]).
///
/// # Examples
///
/// ```no_run
/// use coordinatordb::{Client, SessionOptions, Value};
///
/// # async fn example(db: &Client) -> coordinatordb::Result<()> {
/// let count: u64 = db
///     .session(SessionOptions::default(), |sess| async move {
///         sess.use_database("default").await?;
///         sess.exec("CREATE TEMPORARY TABLE scratch (id UInt64)").await?;
///         sess.insert("scratch", vec![vec![Value::Uint(1)], vec![Value::Uint(2)]])
///             .await?;
///         sess.prepare("count_above", "SELECT count() FROM scratch WHERE id > $1")
///             .await?;
///         let n: u64 = sess
///             .execute_prepared("count_above", &[Value::Uint(0)])
///             .await?
///             .scalar()
///             .await?;
///         sess.deallocate("count_above").await?;
///         Ok(n)
///     })
///     .await?;
/// assert_eq!(count, 2);
/// # Ok(())
/// # }
/// ```
#[derive(Debug, Clone)]
pub struct Session {
    inner: Arc<SessionInner>,
}

impl Session {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        transport: Arc<dyn Transport>,
        default_database: String,
        default_timeout_secs: u64,
        default_read_only: bool,
        default_raw_strings: bool,
        default_compression: bool,
        default_query_timeout: Option<Duration>,
        base_headers: &BTreeMap<String, String>,
        base_settings: &BTreeMap<String, String>,
        default_query_id: Option<String>,
        opts: SessionOptions,
    ) -> Result<Self> {
        let timeout_secs = opts.timeout_secs.unwrap_or(default_timeout_secs);
        if timeout_secs == 0 {
            return Err(Error::InvalidConfig(
                "session timeout_secs must be > 0".to_string(),
            ));
        }
        let database = opts.database.unwrap_or(default_database);
        let session_headers = merge_headers_case_insensitive([base_headers, &opts.headers]);
        Ok(Self {
            inner: Arc::new(SessionInner {
                transport,
                session_id: Uuid::new_v4().to_string(),
                timeout_secs,
                default_read_only,
                default_raw_strings,
                default_compression,
                default_query_timeout,
                default_settings: base_settings.clone(),
                default_query_id,
                session_headers,
                database: Mutex::new(database),
                started: AtomicBool::new(false),
                closed: AtomicBool::new(false),
                in_transaction: AtomicBool::new(false),
                active_stream: Mutex::new(None),
            }),
        })
    }

    // -------------------------------------------------------------------------
    // Direct Execution Operations (`CLIENT_CONTRACT.md` §9.2, §9.5)
    // -------------------------------------------------------------------------

    /// Executes a result-producing SQL query on this session and returns a streaming [`QueryResult`].
    pub async fn query(&self, sql: &str) -> Result<QueryResult> {
        self.query_with(sql, RequestOptions::default()).await
    }

    /// Executes a result-producing SQL query with [`RequestOptions`] on this session.
    pub async fn query_with(&self, sql: &str, opts: RequestOptions) -> Result<QueryResult> {
        let start = Instant::now();
        let (slot, guard) = self.inner.acquire_stream_slot()?;
        let bound_sql = bind_positional_args(sql, &opts.args)?;
        let prepared = prepare_for_tsv_with_types(&bound_sql);
        let resp = self.send_execute(prepared, &opts, false).await?;
        let meta = ResponseMeta {
            endpoint: resp.endpoint,
            duration: start.elapsed(),
            http_status: resp.status,
            in_transaction: resp.in_transaction,
            query_id: resp.query_id,
        };
        let raw_strings = opts.raw_strings.unwrap_or(self.inner.default_raw_strings);
        install_stream(&slot, resp.body);
        let abortable: ByteStream = Box::pin(AbortableByteStream { slot });
        QueryResult::from_stream(
            abortable,
            &resp.content_type,
            meta,
            raw_strings,
            guard.disarm(),
        )
        .await
    }

    /// Executes a result-producing SQL query on this session and deserializes all rows into `Vec<T>` via `serde`.
    #[cfg(feature = "serde")]
    pub async fn query_as<T: serde::de::DeserializeOwned>(&self, sql: &str) -> Result<Vec<T>> {
        self.query(sql).await?.all_as::<T>().await
    }

    /// Executes a result-producing SQL query with [`RequestOptions`] on this session and deserializes all rows into `Vec<T>` via `serde`.
    #[cfg(feature = "serde")]
    pub async fn query_as_with<T: serde::de::DeserializeOwned>(
        &self,
        sql: &str,
        opts: RequestOptions,
    ) -> Result<Vec<T>> {
        self.query_with(sql, opts).await?.all_as::<T>().await
    }

    /// Executes a DDL/DML SQL statement on this session and drains the HTTP body.
    pub async fn exec(&self, sql: &str) -> Result<ExecResult> {
        self.exec_with(sql, RequestOptions::default()).await
    }

    /// Executes a DDL/DML SQL statement with [`RequestOptions`] on this session.
    pub async fn exec_with(&self, sql: &str, opts: RequestOptions) -> Result<ExecResult> {
        let start = Instant::now();
        let (slot, _guard) = self.inner.acquire_stream_slot()?;
        let bound_sql = bind_positional_args(sql, &opts.args)?;
        let use_db = parse_use_database(&bound_sql);
        let final_sql = match &use_db {
            Some(db) => format!("USE {}", quote_identifier(db)),
            None => bound_sql,
        };
        let resp = self.send_execute(final_sql, &opts, false).await?;
        let status = resp.status;
        let endpoint = resp.endpoint;
        let in_transaction = resp.in_transaction;
        let query_id = resp.query_id;
        install_stream(&slot, resp.body);
        let abortable: ByteStream = Box::pin(AbortableByteStream { slot });
        drain_stream_checked(abortable).await?;
        if let Some(db) = use_db {
            *self
                .inner
                .database
                .lock()
                .unwrap_or_else(|e| e.into_inner()) = db;
        }
        Ok(ExecResult::from_meta(ResponseMeta {
            endpoint,
            duration: start.elapsed(),
            http_status: status,
            in_transaction,
            query_id,
        }))
    }

    /// Inserts structured rows or raw formatted bytes/streams into `table` on this session.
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
        if self.inner.default_read_only || opts.read_only.unwrap_or(false) {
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

    /// Opens an O(1)-memory streaming [`Batch`] bound to this session.
    pub fn batch(&self, target: &str, opts: BatchOptions) -> Result<Batch> {
        self.open_batch(target, false, opts)
    }

    /// Executes `sql` in any supported CoordinatorDB output [`Format`] on this session.
    pub async fn export(&self, sql: &str, format: Format) -> Result<ExportResult> {
        self.export_with(sql, format, RequestOptions::default())
            .await
    }

    /// Executes `sql` in any output [`Format`] with [`RequestOptions`] on this session.
    pub async fn export_with(
        &self,
        sql: &str,
        format: Format,
        opts: RequestOptions,
    ) -> Result<ExportResult> {
        if !format.is_output() {
            return Err(Error::InvalidConfig(format!(
                "format {} is not an output format",
                format.as_str()
            )));
        }
        let start = Instant::now();
        let (slot, guard) = self.inner.acquire_stream_slot()?;
        let bound_sql = bind_positional_args(sql, &opts.args)?;
        let prepared = prepare_for_format(&bound_sql, format);
        let resp = self.send_execute(prepared, &opts, false).await?;
        let meta = ResponseMeta {
            endpoint: resp.endpoint,
            duration: start.elapsed(),
            http_status: resp.status,
            in_transaction: resp.in_transaction,
            query_id: resp.query_id,
        };
        install_stream(&slot, resp.body);
        let abortable: ByteStream = Box::pin(AbortableByteStream { slot });
        Ok(ExportResult::new(
            abortable,
            resp.content_type,
            meta,
            guard.disarm(),
        ))
    }

    // -------------------------------------------------------------------------
    // Transactions on Session (`CLIENT_CONTRACT.md` §9.5)
    // -------------------------------------------------------------------------

    /// Opens a manual interactive MVCC [`Tx`] borrowing this session (does NOT close the session on commit/rollback).
    pub async fn begin_transaction(&self, mut opts: TxOptions) -> Result<Tx> {
        if self.inner.default_read_only {
            opts.read_only = true;
        }
        Tx::begin(self.clone(), false, opts).await
    }

    /// Runs an interactive MVCC transaction closure borrowing this session (does NOT close the session on exit).
    pub async fn transaction<F, Fut, T>(&self, mut opts: TxOptions, f: F) -> Result<T>
    where
        F: FnMut(Tx) -> Fut,
        Fut: Future<Output = Result<T>>,
    {
        if self.inner.default_read_only {
            opts.read_only = true;
        }
        run_tx_on_session(self.clone(), false, opts, f).await
    }

    // -------------------------------------------------------------------------
    // Session State & Lifecycle Methods (`CLIENT_CONTRACT.md` §9.5)
    // -------------------------------------------------------------------------

    /// Returns the server-side `session_id` (UUIDv4).
    pub fn id(&self) -> &str {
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

    /// Switches the session's active database (`USE <quoted_db>`) (`CLIENT_CONTRACT.md` §9.5).
    pub async fn use_database(&self, db: &str) -> Result<ExecResult> {
        if db.trim().is_empty() {
            return Err(Error::InvalidConfig(
                "database name cannot be empty".to_string(),
            ));
        }
        let sql = format!("USE {}", quote_identifier(db));
        self.exec(&sql).await
    }

    /// Sets a session-scoped setting (`SET <quoted_setting> = <sql_literal>`) (`CLIENT_CONTRACT.md` §9.5).
    pub async fn set(&self, setting: &str, value: impl Into<Value>) -> Result<ExecResult> {
        if setting.trim().is_empty() {
            return Err(Error::InvalidConfig(
                "setting name cannot be empty".to_string(),
            ));
        }
        let literal = format_sql_literal(&value.into())?;
        let sql = format!("SET {} = {literal}", quote_identifier(setting));
        self.exec(&sql).await
    }

    /// Prepares a named server-side statement (`PREPARE <quoted_name> AS <sql>`) (`CLIENT_CONTRACT.md` §9.5).
    pub async fn prepare(&self, name: &str, sql: &str) -> Result<ExecResult> {
        if name.trim().is_empty() {
            return Err(Error::InvalidConfig(
                "prepared statement name cannot be empty".to_string(),
            ));
        }
        let stmt = format!("PREPARE {} AS {sql}", quote_identifier(name));
        self.exec(&stmt).await
    }

    /// Executes a prepared statement (`EXECUTE <quoted_name> [(args...)]`) (`CLIENT_CONTRACT.md` §9.5).
    pub async fn execute_prepared(&self, name: &str, args: &[Value]) -> Result<QueryResult> {
        if name.trim().is_empty() {
            return Err(Error::InvalidConfig(
                "prepared statement name cannot be empty".to_string(),
            ));
        }
        let quoted = quote_identifier(name);
        let stmt = if args.is_empty() {
            format!("EXECUTE {quoted}")
        } else {
            let mut lits = Vec::with_capacity(args.len());
            for arg in args {
                lits.push(format_sql_literal(arg)?);
            }
            format!("EXECUTE {quoted}({})", lits.join(", "))
        };
        self.query(&stmt).await
    }

    /// Deallocates a prepared statement (`DEALLOCATE PREPARE <quoted_name>`) (`CLIENT_CONTRACT.md` §9.5).
    pub async fn deallocate(&self, name: &str) -> Result<ExecResult> {
        if name.trim().is_empty() {
            return Err(Error::InvalidConfig(
                "prepared statement name cannot be empty".to_string(),
            ));
        }
        let stmt = format!("DEALLOCATE PREPARE {}", quote_identifier(name));
        self.exec(&stmt).await
    }

    /// Closes any active streaming cursor and terminates the server-side session (`session_close=1`),
    /// forwarding session headers (`H-3`, `H-7`).
    pub async fn close(&self) -> Result<()> {
        if self.inner.closed.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        // Contract §3.6 (H-3): drop any active streaming response BEFORE sending session_close=1.
        let aborted_active = self.inner.abort_active_stream();

        if !self.inner.started.load(Ordering::Acquire) {
            return Ok(());
        }
        self.inner.in_transaction.store(false, Ordering::Release);
        // When we just aborted an active HTTP stream, the server may take a few milliseconds
        // to observe the closed socket and release the session reservation before accepting
        // `session_close=1`. Retry briefly on `INVALID_TRANSACTION_STATE` in that case.
        let max_attempts = if aborted_active { 12u32 } else { 1u32 };
        let mut delay = Duration::from_millis(5);
        for attempt in 0..max_attempts {
            match self
                .inner
                .transport
                .close_session(
                    self.inner.session_id.clone(),
                    self.inner.session_headers.clone(),
                    None,
                )
                .await
            {
                Ok(()) => return Ok(()),
                Err(err)
                    if aborted_active
                        && attempt + 1 < max_attempts
                        && err.is_code(crate::error::ErrorCode::INVALID_TRANSACTION_STATE) =>
                {
                    tokio::time::sleep(delay).await;
                    delay = (delay * 2).min(Duration::from_millis(100));
                }
                Err(err) => return Err(err),
            }
        }
        Ok(())
    }

    // -------------------------------------------------------------------------
    // Internal Helpers
    // -------------------------------------------------------------------------

    /// Internal helper used by [`Tx`] for transaction control statements (`BEGIN [READ ONLY]`,
    /// `COMMIT`, `ROLLBACK`, `SAVEPOINT`, etc.), which MUST always be sent via `POST` even on a
    /// read-only session.
    pub(crate) async fn exec_control(
        &self,
        sql: &str,
        headers: &BTreeMap<String, String>,
    ) -> Result<ExecResult> {
        let start = Instant::now();
        let (slot, _guard) = self.inner.acquire_stream_slot()?;
        let opts = RequestOptions {
            headers: headers.clone(),
            ..RequestOptions::default()
        };
        let resp = self.send_execute(sql.to_string(), &opts, true).await?;
        let status = resp.status;
        let endpoint = resp.endpoint;
        let in_transaction = resp.in_transaction;
        let query_id = resp.query_id;
        install_stream(&slot, resp.body);
        let abortable: ByteStream = Box::pin(AbortableByteStream { slot });
        drain_stream_checked(abortable).await?;
        Ok(ExecResult::from_meta(ResponseMeta {
            endpoint,
            duration: start.elapsed(),
            http_status: status,
            in_transaction,
            query_id,
        }))
    }

    async fn insert_raw_stream(
        &self,
        table: &str,
        format: Format,
        body: ByteStream,
        opts: InsertOptions,
    ) -> Result<InsertResult> {
        let start = Instant::now();
        let (_slot, _guard) = self.inner.acquire_stream_slot()?;
        let insert_sql = build_table_insert_sql(table, &opts.columns)?;
        let query = normalize_batch_insert_sql(&insert_sql, format)?;
        let encoded_params = encode_params(&opts.params)?;
        let settings = merge_settings(&self.inner.default_settings, &opts.settings)?;
        let query_id = opts
            .query_id
            .or_else(|| self.inner.default_query_id.clone());
        if let Some(qid) = query_id.as_deref() {
            validate_query_id(qid)?;
        }
        let headers = merge_headers_case_insensitive([&self.inner.session_headers, &opts.headers]);
        let db = opts.database.unwrap_or_else(|| {
            self.inner
                .database
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone()
        });
        let req = InsertRequest {
            database: db,
            query,
            params: encoded_params,
            session: Some(self.inner.session_params()),
            timeout: opts.timeout.or(self.inner.default_query_timeout),
            headers,
            settings,
            query_id,
            body,
        };
        let res = self.inner.transport.insert(req).await;
        match res {
            Ok(resp) => {
                self.inner.update_state(resp.in_transaction, true);
                let meta = ResponseMeta {
                    endpoint: resp.endpoint,
                    duration: start.elapsed(),
                    http_status: resp.status,
                    in_transaction: resp.in_transaction,
                    query_id: resp.query_id,
                };
                Ok(InsertResult::new(0, 1, meta))
            }
            Err(err) => {
                if let Some(s) = err.as_server() {
                    self.inner.update_state(s.in_transaction, false);
                }
                Err(err)
            }
        }
    }

    pub(crate) fn open_batch(
        &self,
        target: &str,
        force_table: bool,
        mut opts: BatchOptions,
    ) -> Result<Batch> {
        if self.inner.default_read_only {
            return Err(Error::InvalidConfig(
                "cannot open batch on a read-only session".to_string(),
            ));
        }
        let settings = merge_settings(&self.inner.default_settings, &opts.settings)?;
        let query_id = opts
            .query_id
            .take()
            .or_else(|| self.inner.default_query_id.clone());
        if let Some(qid) = query_id.as_deref() {
            validate_query_id(qid)?;
        }
        let (res, guard) = self.inner.acquire_active_resource()?;
        let abort_slot = Arc::clone(&res.batch_abort);
        let headers = merge_headers_case_insensitive([&self.inner.session_headers, &opts.headers]);
        if opts.timeout.is_none() {
            opts.timeout = self.inner.default_query_timeout;
        }
        let db = opts.database.clone().unwrap_or_else(|| {
            self.inner
                .database
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone()
        });
        let inner = Arc::clone(&self.inner);
        let on_in_tx = Arc::new(move |in_tx: Option<bool>, ok: bool| {
            inner.update_state(in_tx, ok);
        });
        Batch::new(
            Arc::clone(&self.inner.transport),
            db,
            target,
            force_table,
            opts,
            headers,
            settings,
            query_id,
            Some(self.inner.session_params()),
            Some(on_in_tx),
            guard.disarm(),
            Some(abort_slot),
        )
    }

    async fn send_execute(
        &self,
        sql: String,
        opts: &RequestOptions,
        force_post_control: bool,
    ) -> Result<crate::transport::TransportResponse> {
        let encoded_params = encode_params(&opts.params)?;
        let read_only = if force_post_control {
            false
        } else {
            self.inner.default_read_only || opts.read_only.unwrap_or(false)
        };
        let (settings, compression, query_id) = if force_post_control {
            (BTreeMap::new(), false, None)
        } else {
            let merged_settings = merge_settings(&self.inner.default_settings, &opts.settings)?;
            let qid = opts
                .query_id
                .clone()
                .or_else(|| self.inner.default_query_id.clone());
            if let Some(id) = qid.as_deref() {
                validate_query_id(id)?;
            }
            (merged_settings, self.inner.default_compression, qid)
        };
        let headers = merge_headers_case_insensitive([&self.inner.session_headers, &opts.headers]);
        let db = opts.database.clone().unwrap_or_else(|| {
            self.inner
                .database
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone()
        });
        let req = TransportRequest {
            database: db,
            sql,
            params: encoded_params,
            read_only,
            session: Some(self.inner.session_params()),
            timeout: opts.timeout.or(self.inner.default_query_timeout),
            headers,
            settings,
            compression,
            query_id,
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

fn install_stream(slot: &SharedStreamSlot, body: ByteStream) {
    let mut state = slot.lock().unwrap_or_else(|e| e.into_inner());
    if !state.aborted {
        state.stream = Some(body);
    }
}

pub(crate) fn encode_params(params: &BTreeMap<String, Value>) -> Result<BTreeMap<String, String>> {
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
