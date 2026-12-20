//! Interactive MVCC ACID transactions (`Tx`) with savepoints, strict isolation validation,
//! safe commit failure rollback (`H-2`), and callback-level `TRANSACTION_CONFLICT` retries.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use crate::batch::Batch;
use crate::error::{Error, ErrorCode, Result};
use crate::format::Format;
use crate::options::{merge_headers_case_insensitive, BatchOptions, QueryOptions, TxOptions};
use crate::rows::{ExportStream, FromValue, Row, Rows};
use crate::session::Session;
use crate::sql::quote_identifier;
use crate::transport::jitter_fraction;
use crate::tsv::ByteStream;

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
/// Cheaply cloneable handle backed by a stateful [`Session`].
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

    /// Returns the underlying stateful `session_id`.
    pub fn session_id(&self) -> &str {
        self.inner.session.session_id()
    }

    /// Returns `true` if this transaction has already been committed or rolled back.
    pub fn is_done(&self) -> bool {
        self.inner.done.load(Ordering::Acquire)
    }

    fn ensure_open(&self) -> Result<()> {
        if self.inner.done.load(Ordering::Acquire) {
            return Err(Error::TxDone);
        }
        Ok(())
    }

    fn apply_query_opts(&self, mut opts: QueryOptions) -> QueryOptions {
        if !self.inner.headers.is_empty() {
            opts.headers = merge_headers_case_insensitive([&self.inner.headers, &opts.headers]);
        }
        if self.inner.read_only {
            opts.read_only = Some(true);
        }
        opts
    }

    /// Executes a SQL statement within this transaction.
    pub async fn exec(&self, sql: &str) -> Result<()> {
        self.exec_with(sql, QueryOptions::default()).await
    }

    /// Executes a SQL statement with [`QueryOptions`] within this transaction.
    pub async fn exec_with(&self, sql: &str, opts: QueryOptions) -> Result<()> {
        self.ensure_open()?;
        let opts = self.apply_query_opts(opts);
        self.inner.session.exec_with(sql, opts).await
    }

    /// Executes a query within this transaction (read-your-own-writes) and returns streaming [`Rows`].
    pub async fn query(&self, sql: &str) -> Result<Rows> {
        self.query_with(sql, QueryOptions::default()).await
    }

    /// Executes a query with [`QueryOptions`] within this transaction.
    pub async fn query_with(&self, sql: &str, opts: QueryOptions) -> Result<Rows> {
        self.ensure_open()?;
        let opts = self.apply_query_opts(opts);
        self.inner.session.query_with(sql, opts).await
    }

    /// Executes a query within this transaction and collects all rows.
    pub async fn query_all(&self, sql: &str) -> Result<Vec<Row>> {
        self.query_all_with(sql, QueryOptions::default()).await
    }

    /// Executes a query with [`QueryOptions`] within this transaction and collects all rows.
    pub async fn query_all_with(&self, sql: &str, opts: QueryOptions) -> Result<Vec<Row>> {
        self.ensure_open()?;
        let opts = self.apply_query_opts(opts);
        self.inner.session.query_all_with(sql, opts).await
    }

    /// Executes a query within this transaction and extracts the scalar value from column 0, row 0.
    pub async fn query_scalar<T: FromValue>(&self, sql: &str) -> Result<T> {
        self.query_scalar_with(sql, QueryOptions::default()).await
    }

    /// Executes a query with [`QueryOptions`] within this transaction and extracts a scalar.
    pub async fn query_scalar_with<T: FromValue>(
        &self,
        sql: &str,
        opts: QueryOptions,
    ) -> Result<T> {
        self.ensure_open()?;
        let opts = self.apply_query_opts(opts);
        self.inner.session.query_scalar_with(sql, opts).await
    }

    /// Exports query results in any output format within this transaction.
    pub async fn export_stream(
        &self,
        sql: &str,
        format: Format,
        opts: QueryOptions,
    ) -> Result<ExportStream> {
        self.ensure_open()?;
        let opts = self.apply_query_opts(opts);
        self.inner.session.export_stream(sql, format, opts).await
    }

    /// Streams raw bytes into `INSERT ... FORMAT <format>` within this transaction.
    pub async fn insert_stream(
        &self,
        insert_sql: &str,
        format: Format,
        body: ByteStream,
        opts: QueryOptions,
    ) -> Result<()> {
        self.ensure_open()?;
        let opts = self.apply_query_opts(opts);
        self.inner
            .session
            .insert_stream(insert_sql, format, body, opts)
            .await
    }

    /// Creates a streaming [`Batch`] bound to this transaction.
    pub fn prepare_batch(&self, insert_sql: &str, mut opts: BatchOptions) -> Result<Batch> {
        self.ensure_open()?;
        if self.inner.read_only {
            return Err(Error::InvalidConfig(
                "cannot prepare_batch inside a read-only transaction".to_string(),
            ));
        }
        if !self.inner.headers.is_empty() {
            opts.headers = merge_headers_case_insensitive([&self.inner.headers, &opts.headers]);
        }
        self.inner.session.prepare_batch(insert_sql, opts)
    }

    /// Creates a named savepoint (`SAVEPOINT <ident>`). Rejects empty/whitespace names (`M-9`).
    pub async fn savepoint(&self, name: &str) -> Result<()> {
        self.ensure_open()?;
        let ident = validate_savepoint_name(name)?;
        self.inner
            .session
            .exec_control(&format!("SAVEPOINT {ident}"), &self.inner.headers)
            .await
    }

    /// Rolls back to a named savepoint (`ROLLBACK TO SAVEPOINT <ident>`).
    pub async fn rollback_to(&self, name: &str) -> Result<()> {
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
    pub async fn release_savepoint(&self, name: &str) -> Result<()> {
        self.ensure_open()?;
        let ident = validate_savepoint_name(name)?;
        self.inner
            .session
            .exec_control(&format!("RELEASE SAVEPOINT {ident}"), &self.inner.headers)
            .await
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
            Ok(()) => {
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
    Fut: std::future::Future<Output = Result<T>>,
{
    opts.isolation.validate()?;
    let max_retries = opts.max_retries;
    let base_delay = opts.retry_base_delay;
    let max_delay = opts.retry_max_delay;

    let mut attempt = 0u32;
    loop {
        let tx = Tx::begin(session.clone(), false, opts.clone()).await?;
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

        match final_res {
            Ok(val) => {
                if owns_session {
                    let _ = session.close().await;
                }
                return Ok(val);
            }
            Err(err) if attempt < max_retries && err.is_code(ErrorCode::TRANSACTION_CONFLICT) => {
                let delay = conflict_backoff(attempt, base_delay, max_delay);
                attempt += 1;
                tokio::time::sleep(delay).await;
            }
            Err(err) => {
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
