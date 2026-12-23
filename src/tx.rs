//! Interactive MVCC ACID transactions ([`Tx`]) implementing [`crate::Executor`]
//! (`query`, `exec`, `insert`, `batch`, `export`), manual and scoped savepoints,
//! strict isolation validation, safe commit failure rollback (`H-2`), and callback-level
//! `TRANSACTION_CONFLICT` retries.

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use crate::batch::Batch;
use crate::error::{Error, ErrorCode, Result};
use crate::format::Format;
use crate::options::{
    merge_headers_case_insensitive, BatchOptions, InsertData, InsertOptions, RequestOptions,
    TxOptions,
};
use crate::rows::{ExecResult, ExportResult, InsertResult, QueryResult};
use crate::session::Session;
use crate::sql::quote_identifier;
use crate::transport::jitter_fraction;

#[derive(Debug)]
struct TxInner {
    session: Session,
    owns_session: bool,
    read_only: bool,
    headers: BTreeMap<String, String>,
    done: AtomicBool,
}

/// Interactive MVCC Snapshot Isolation (`REPEATABLE READ`) transaction.
///
/// Prefer [`crate::Client::transaction`] (or [`Session::transaction`]) for automatic
/// `COMMIT` / `ROLLBACK` cleanup and optional retry on [`ErrorCode::TRANSACTION_CONFLICT`], or
/// open manually via [`crate::Client::begin_transaction`] / [`Session::begin_transaction`].
///
/// Cheaply cloneable handle backed by a stateful [`Session`]. Implements [`crate::Executor`]
/// ([`Tx::query`], [`Tx::exec`], [`Tx::insert`], [`Tx::batch`], [`Tx::export`]), plus transaction
/// control methods ([`Tx::session_id`], [`Tx::in_transaction`], [`Tx::savepoint`],
/// [`Tx::with_savepoint`], [`Tx::rollback_to`], [`Tx::release_savepoint`], [`Tx::commit`],
/// [`Tx::rollback`]).
///
/// # Examples
///
/// ```no_run
/// use coordinatordb::{Client, RequestOptions, TxOptions, Value};
///
/// # async fn example(db: &Client) -> coordinatordb::Result<()> {
/// db.transaction(TxOptions::default().with_max_retries(3), |tx| async move {
///     let bal: i64 = tx
///         .query("SELECT balance FROM accounts WHERE id = 1")
///         .await?
///         .scalar()
///         .await?;
///     tx.exec_with(
///         "UPDATE accounts SET balance = ? WHERE id = 1",
///         RequestOptions::default().with_arg(Value::Int(bal + 10)),
///     )
///     .await?;
///     Ok(())
/// })
/// .await
/// # }
/// ```
#[derive(Debug, Clone)]
pub struct Tx {
    inner: Arc<TxInner>,
}

impl Tx {
    pub(crate) async fn begin(
        session: Session,
        owns_session: bool,
        opts: TxOptions,
    ) -> Result<Self> {
        opts.isolation.validate()?;
        let begin_sql = if opts.read_only {
            "BEGIN READ ONLY"
        } else {
            "BEGIN"
        };
        if let Err(err) = session.exec_control(begin_sql, &opts.headers).await {
            if owns_session {
                let _ = session.close().await;
            }
            return Err(err);
        }
        Ok(Self {
            inner: Arc::new(TxInner {
                session,
                owns_session,
                read_only: opts.read_only,
                headers: opts.headers,
                done: AtomicBool::new(false),
            }),
        })
    }

    // -------------------------------------------------------------------------
    // Direct Execution Operations (`CLIENT_CONTRACT.md` §9.2, §9.5)
    // -------------------------------------------------------------------------

    /// Executes a result-producing SQL query inside this transaction.
    pub async fn query(&self, sql: &str) -> Result<QueryResult> {
        self.query_with(sql, RequestOptions::default()).await
    }

    /// Executes a result-producing SQL query with [`RequestOptions`] inside this transaction.
    pub async fn query_with(&self, sql: &str, opts: RequestOptions) -> Result<QueryResult> {
        self.ensure_open()?;
        let opts = self.apply_request_opts(opts);
        self.inner.session.query_with(sql, opts).await
    }

    /// Executes a result-producing SQL query inside this transaction and deserializes all rows into `Vec<T>` via `serde`.
    #[cfg(feature = "serde")]
    pub async fn query_as<T: serde::de::DeserializeOwned>(&self, sql: &str) -> Result<Vec<T>> {
        self.query(sql).await?.all_as::<T>().await
    }

    /// Executes a result-producing SQL query with [`RequestOptions`] inside this transaction and deserializes all rows into `Vec<T>` via `serde`.
    #[cfg(feature = "serde")]
    pub async fn query_as_with<T: serde::de::DeserializeOwned>(
        &self,
        sql: &str,
        opts: RequestOptions,
    ) -> Result<Vec<T>> {
        self.query_with(sql, opts).await?.all_as::<T>().await
    }

    /// Executes a DDL/DML SQL statement inside this transaction.
    pub async fn exec(&self, sql: &str) -> Result<ExecResult> {
        self.exec_with(sql, RequestOptions::default()).await
    }

    /// Executes a DDL/DML SQL statement with [`RequestOptions`] inside this transaction.
    pub async fn exec_with(&self, sql: &str, opts: RequestOptions) -> Result<ExecResult> {
        self.ensure_open()?;
        let opts = self.apply_request_opts(opts);
        self.inner.session.exec_with(sql, opts).await
    }

    /// Inserts structured rows or raw formatted bytes/streams into `table` inside this transaction.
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
        let opts = self.apply_insert_opts(opts);
        self.inner.session.insert_with(table, data, opts).await
    }

    /// Opens an O(1)-memory streaming [`Batch`] inside this transaction.
    pub fn batch(&self, target: &str, mut opts: BatchOptions) -> Result<Batch> {
        self.ensure_open()?;
        if self.inner.read_only {
            return Err(Error::InvalidConfig(
                "cannot open batch inside a read-only transaction".to_string(),
            ));
        }
        if !self.inner.headers.is_empty() {
            opts.headers = merge_headers_case_insensitive([&self.inner.headers, &opts.headers]);
        }
        self.inner.session.open_batch(target, false, opts)
    }

    /// Executes `sql` in any supported CoordinatorDB output [`Format`] inside this transaction.
    pub async fn export(&self, sql: &str, format: Format) -> Result<ExportResult> {
        self.export_with(sql, format, RequestOptions::default())
            .await
    }

    /// Executes `sql` in any output [`Format`] with [`RequestOptions`] inside this transaction.
    pub async fn export_with(
        &self,
        sql: &str,
        format: Format,
        opts: RequestOptions,
    ) -> Result<ExportResult> {
        self.ensure_open()?;
        let opts = self.apply_request_opts(opts);
        self.inner.session.export_with(sql, format, opts).await
    }

    // -------------------------------------------------------------------------
    // Transaction Control Methods (`CLIENT_CONTRACT.md` §9.5)
    // -------------------------------------------------------------------------

    /// Returns the underlying stateful `session_id`.
    pub fn session_id(&self) -> &str {
        self.inner.session.id()
    }

    /// Returns `true` if this transaction is active and the server reports an open transaction
    /// (`X-CoordinatorDB-In-Transaction: 1`).
    pub fn in_transaction(&self) -> bool {
        !self.is_done() && self.inner.session.in_transaction()
    }

    pub(crate) fn is_done(&self) -> bool {
        self.inner.done.load(Ordering::Acquire)
    }

    fn ensure_open(&self) -> Result<()> {
        if self.inner.done.load(Ordering::Acquire) {
            return Err(Error::TxDone);
        }
        Ok(())
    }

    fn apply_request_opts(&self, mut opts: RequestOptions) -> RequestOptions {
        if !self.inner.headers.is_empty() {
            opts.headers = merge_headers_case_insensitive([&self.inner.headers, &opts.headers]);
        }
        if self.inner.read_only {
            opts.read_only = Some(true);
        }
        opts
    }

    fn apply_insert_opts(&self, mut opts: InsertOptions) -> InsertOptions {
        if !self.inner.headers.is_empty() {
            opts.headers = merge_headers_case_insensitive([&self.inner.headers, &opts.headers]);
        }
        if self.inner.read_only {
            opts.read_only = Some(true);
        }
        opts
    }

    /// Creates a named savepoint (`SAVEPOINT <ident>`). Rejects empty/whitespace names (`M-9`).
    pub async fn savepoint(&self, name: &str) -> Result<ExecResult> {
        self.ensure_open()?;
        let ident = validate_savepoint_name(name)?;
        self.inner
            .session
            .exec_control(&format!("SAVEPOINT {ident}"), &self.inner.headers)
            .await
    }

    /// Rolls back to a named savepoint (`ROLLBACK TO SAVEPOINT <ident>`).
    pub async fn rollback_to(&self, name: &str) -> Result<ExecResult> {
        self.ensure_open()?;
        let ident = validate_savepoint_name(name)?;
        self.inner
            .session
            .exec_control(
                &format!("ROLLBACK TO SAVEPOINT {ident}"),
                &self.inner.headers,
            )
            .await
    }

    /// Releases a named savepoint (`RELEASE SAVEPOINT <ident>`).
    pub async fn release_savepoint(&self, name: &str) -> Result<ExecResult> {
        self.ensure_open()?;
        let ident = validate_savepoint_name(name)?;
        self.inner
            .session
            .exec_control(&format!("RELEASE SAVEPOINT {ident}"), &self.inner.headers)
            .await
    }

    /// Runs a scoped closure inside a named savepoint (`CLIENT_CONTRACT.md` §9.5).
    ///
    /// Executes `SAVEPOINT <quoted>`, invokes `f(tx)`, executes `RELEASE SAVEPOINT <quoted>` on
    /// `Ok`, or best-effort `ROLLBACK TO SAVEPOINT <quoted>` on `Err` (propagating the original error).
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use coordinatordb::{Client, TxOptions, Value};
    ///
    /// # async fn example(db: &Client) -> coordinatordb::Result<()> {
    /// db.transaction(TxOptions::default(), |tx| async move {
    ///     tx.with_savepoint("sp1", |tx| async move {
    ///         tx.insert("events", vec![vec![Value::Uint(1)]]).await?;
    ///         Ok(())
    ///     })
    ///     .await
    /// })
    /// .await
    /// # }
    /// ```
    pub async fn with_savepoint<F, Fut, T>(&self, name: &str, f: F) -> Result<T>
    where
        F: FnOnce(Tx) -> Fut,
        Fut: Future<Output = Result<T>>,
    {
        self.savepoint(name).await?;
        let mut guard = SavepointDropGuard {
            tx: self.clone(),
            name: name.to_string(),
            armed: true,
        };
        let res = f(self.clone()).await;
        guard.armed = false;
        match res {
            Ok(val) => {
                self.release_savepoint(name).await?;
                Ok(val)
            }
            Err(err) => {
                if !self.is_done() {
                    let _ = self.rollback_to(name).await;
                }
                Err(err)
            }
        }
    }

    /// Commits the transaction (`COMMIT`) and closes the underlying session if owned.
    ///
    /// Contract §3.5 (`H-2`): does NOT mark `done = true` before `COMMIT` succeeds on a borrowed
    /// session (`!owns_session`), so a subsequent `rollback()` still cleanly rolls back a failed commit.
    pub async fn commit(&self) -> Result<()> {
        self.ensure_open()?;
        let commit_res = self
            .inner
            .session
            .exec_control("COMMIT", &self.inner.headers)
            .await;
        match commit_res {
            Ok(_) => {
                self.inner.done.store(true, Ordering::Release);
                if self.inner.owns_session {
                    let _ = self.inner.session.close().await;
                }
                Ok(())
            }
            Err(err) => {
                if self.inner.owns_session {
                    self.inner.done.store(true, Ordering::Release);
                    let _ = self.inner.session.close().await;
                }
                Err(err)
            }
        }
    }

    /// Rolls back the transaction (`ROLLBACK`) and closes the underlying session if owned.
    ///
    /// Idempotent: calling `rollback()` after `commit()` or a prior `rollback()` is a no-op (`Ok(())`).
    pub async fn rollback(&self) -> Result<()> {
        if self.inner.done.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        let mut rb_err = None;
        if let Err(err) = self
            .inner
            .session
            .exec_control("ROLLBACK", &self.inner.headers)
            .await
        {
            // Ignore INVALID_TRANSACTION_STATE (1014) if server already aborted the tx.
            if !err.is_code(ErrorCode::INVALID_TRANSACTION_STATE) {
                rb_err = Some(err);
            }
        }
        if self.inner.owns_session {
            let _ = self.inner.session.close().await;
        }
        match rb_err {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }
}

struct SavepointDropGuard {
    tx: Tx,
    name: String,
    armed: bool,
}

impl Drop for SavepointDropGuard {
    fn drop(&mut self) {
        if self.armed && !self.tx.is_done() {
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                let tx = self.tx.clone();
                let name = std::mem::take(&mut self.name);
                handle.spawn(async move {
                    let _ = tx.rollback_to(&name).await;
                });
            }
        }
    }
}

struct ScopedTxCleanupGuard {
    session: Session,
    owns_session: bool,
    active_tx: Option<Tx>,
    armed: bool,
}

impl Drop for ScopedTxCleanupGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let tx = self.active_tx.take();
            let session = self.session.clone();
            let owns = self.owns_session;
            handle.spawn(async move {
                if let Some(tx) = tx {
                    if !tx.is_done() {
                        let _ = tx.rollback().await;
                    }
                }
                if owns {
                    let _ = session.close().await;
                }
            });
        }
    }
}

fn validate_savepoint_name(name: &str) -> Result<String> {
    if name.trim().is_empty() {
        return Err(Error::InvalidSavepoint(
            "savepoint name cannot be empty or whitespace".to_string(),
        ));
    }
    Ok(quote_identifier(name))
}

pub(crate) async fn run_tx_on_session<F, Fut, T>(
    session: Session,
    owns_session: bool,
    opts: TxOptions,
    mut f: F,
) -> Result<T>
where
    F: FnMut(Tx) -> Fut,
    Fut: Future<Output = Result<T>>,
{
    if let Err(err) = opts.isolation.validate() {
        if owns_session {
            let _ = session.close().await;
        }
        return Err(err);
    }
    let max_retries = opts.max_retries;
    let base_delay = opts.retry_base_delay;
    let max_delay = opts.retry_max_delay;

    let mut cleanup = ScopedTxCleanupGuard {
        session: session.clone(),
        owns_session,
        active_tx: None,
        armed: true,
    };

    let mut attempt = 0u32;
    loop {
        let tx = match Tx::begin(session.clone(), false, opts.clone()).await {
            Ok(tx) => tx,
            Err(err) => {
                cleanup.armed = false;
                if owns_session {
                    let _ = session.close().await;
                }
                return Err(err);
            }
        };
        cleanup.active_tx = Some(tx.clone());
        let cb_res = f(tx.clone()).await;

        let final_res = match cb_res {
            Ok(val) => {
                if tx.is_done() {
                    Ok(val)
                } else {
                    match tx.commit().await {
                        Ok(()) => Ok(val),
                        Err(commit_err) => {
                            // Contract §3.5 (H-2): clean up open/aborted tx on failed COMMIT.
                            if !tx.is_done() && session.in_transaction() {
                                let _ = tx.rollback().await;
                            }
                            Err(commit_err)
                        }
                    }
                }
            }
            Err(cb_err) => {
                if !tx.is_done() {
                    let _ = tx.rollback().await;
                }
                Err(cb_err)
            }
        };
        cleanup.active_tx = None;

        match final_res {
            Ok(val) => {
                cleanup.armed = false;
                if owns_session {
                    let _ = session.close().await;
                }
                return Ok(val);
            }
            Err(err) if attempt < max_retries && err.is_transaction_conflict() => {
                let delay = conflict_backoff(attempt, base_delay, max_delay);
                attempt += 1;
                tokio::time::sleep(delay).await;
            }
            Err(err) => {
                cleanup.armed = false;
                if owns_session {
                    let _ = session.close().await;
                }
                return Err(err);
            }
        }
    }
}

fn conflict_backoff(attempt: u32, base: Duration, max: Duration) -> Duration {
    let base_ms = base.as_millis().max(1) as u64;
    let max_ms = max.as_millis().max(base_ms as u128) as u64;
    let exp = base_ms.saturating_mul(1u64.checked_shl(attempt.min(16)).unwrap_or(u64::MAX));
    let capped = exp.min(max_ms);
    let ms = ((capped as f64) * (0.5 + 0.5 * jitter_fraction())).round() as u64;
    Duration::from_millis(ms.max(1))
}
