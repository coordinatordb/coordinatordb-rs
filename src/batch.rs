//! O(1)-memory streaming batch inserter (`Batch`) over chunked HTTP `POST`.
//!
//! Defaults to `FORMAT sql_values` (`CLIENT_CONTRACT.md` §7) to preserve exact distinction
//! between `""` / `"NULL"` and SQL `NULL`, high-precision `Decimal(38, 10)`, and 128/256-bit integers.
//! Also supports `FORMAT tsv`. Validates and encodes the first row BEFORE opening the HTTP request (`L-1`).

use std::collections::BTreeMap;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use bytes::Bytes;
use futures_core::Stream;
use std::sync::Mutex;
use tokio::sync::mpsc;
use tokio::task::{AbortHandle, JoinHandle};

use crate::error::{Error, Result};
use crate::format::Format;
use crate::options::BatchOptions;
use crate::rows::OnCloseHook;
use crate::sql::{extract_insert_column_list, format_sql_literal, normalize_batch_insert_sql};
use crate::transport::{InsertRequest, SessionParams, Transport};
use crate::tsv::{encode_tsv_cell, ByteStream};
use crate::types::Value;

const CHANNEL_CAPACITY: usize = 16;
const FLUSH_BUFFER_BYTES: usize = 64 * 1024;

pub(crate) type InTxCallback = Arc<dyn Fn(Option<bool>, bool) + Send + Sync>;
pub(crate) type BatchAbortSlot = Arc<Mutex<Option<AbortHandle>>>;

/// Streaming batch inserter created via `Client::prepare_batch`, `Session::prepare_batch`, or `Tx::prepare_batch`.
pub struct Batch {
    transport: Arc<dyn Transport>,
    database: String,
    insert_query: String,
    format: Format,
    expected_cols: Option<usize>,
    batch_size: usize,
    headers: BTreeMap<String, String>,
    timeout: Option<std::time::Duration>,
    session: Option<SessionParams>,
    on_in_tx: Option<InTxCallback>,
    on_close: Option<OnCloseHook>,
    abort_slot: Option<BatchAbortSlot>,

    // Lazy streaming state (started on first validated row!)
    tx: Option<mpsc::Sender<Result<Bytes>>>,
    task: Option<JoinHandle<Result<Option<bool>>>>,
    buf: Vec<u8>,
    rows_buffered: usize,
    total_rows: u64,
    finished: bool,
}

impl std::fmt::Debug for Batch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Batch")
            .field("insert_query", &self.insert_query)
            .field("format", &self.format)
            .field("total_rows", &self.total_rows)
            .field("finished", &self.finished)
            .finish()
    }
}

impl Batch {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        transport: Arc<dyn Transport>,
        database: String,
        sql: &str,
        opts: BatchOptions,
        headers: BTreeMap<String, String>,
        session: Option<SessionParams>,
        on_in_tx: Option<InTxCallback>,
        on_close: Option<OnCloseHook>,
        abort_slot: Option<BatchAbortSlot>,
    ) -> Result<Self> {
        if !matches!(opts.format, Format::SqlValues | Format::Tsv) {
            return Err(Error::InvalidConfig(format!(
                "Batch supports Format::SqlValues or Format::Tsv, got {} (use insert_stream for arbitrary formats)",
                opts.format
            )));
        }
        let insert_query = normalize_batch_insert_sql(sql, opts.format)?;
        let expected_cols = extract_insert_column_list(&insert_query).map(|c| c.len());

        Ok(Self {
            transport,
            database,
            insert_query,
            format: opts.format,
            expected_cols,
            batch_size: opts.batch_size.max(1),
            headers,
            timeout: opts.timeout,
            session,
            on_in_tx,
            on_close,
            abort_slot,
            tx: None,
            task: None,
            buf: Vec::with_capacity(FLUSH_BUFFER_BYTES),
            rows_buffered: 0,
            total_rows: 0,
            finished: false,
        })
    }

    /// Returns the number of rows appended so far.
    pub fn rows_appended(&self) -> u64 {
        self.total_rows
    }

    /// Encodes and appends a single row to the streaming batch.
    ///
    /// Row validation & encoding happen BEFORE opening the underlying HTTP stream (`L-1`).
    pub async fn append(&mut self, values: &[Value]) -> Result<()> {
        if self.finished {
            return Err(Error::Protocol("batch is already finished".to_string()));
        }
        if values.is_empty() {
            return Err(Error::InvalidConfig(
                "batch row cannot be empty".to_string(),
            ));
        }
        if let Some(expected) = self.expected_cols {
            if values.len() != expected {
                return Err(Error::InvalidConfig(format!(
                    "batch row has {} values, expected {expected} columns",
                    values.len()
                )));
            }
        }

        // Encode row into temporary bytes first so invalid rows fail BEFORE spawning HTTP stream.
        let encoded = self.encode_row(values)?;
        self.ensure_stream_started();

        if self.format == Format::SqlValues && self.total_rows > 0 {
            self.buf.extend_from_slice(b",\n");
        }
        self.buf.extend_from_slice(&encoded);
        if self.format == Format::Tsv {
            self.buf.push(b'\n');
        }
        self.rows_buffered += 1;
        self.total_rows += 1;

        if self.rows_buffered >= self.batch_size || self.buf.len() >= FLUSH_BUFFER_BYTES {
            self.flush_buffer().await?;
        }
        Ok(())
    }

    /// Flushes remaining buffered rows, closes the request body, and awaits server confirmation.
    ///
    /// Calling `send()` on an empty batch (0 appended rows) is a clean no-op.
    pub async fn send(mut self) -> Result<u64> {
        if self.finished {
            return Ok(self.total_rows);
        }
        self.finished = true;

        if self.total_rows == 0 {
            self.release_guard();
            return Ok(0);
        }

        if !self.buf.is_empty() {
            if let Err(err) = self.flush_buffer().await {
                // Prefer the underlying server error if the task already failed early!
                drop(self.tx.take());
                let res = self.await_task().await;
                self.release_guard();
                return match res {
                    Err(server_err) => Err(server_err),
                    Ok(_) => Err(err),
                };
            }
        }
        // Close sender so HTTP chunked body terminates cleanly.
        drop(self.tx.take());

        let res = self.await_task().await;
        self.release_guard();
        res?;
        Ok(self.total_rows)
    }

    /// Aborts an in-progress batch without committing remaining rows.
    pub async fn abort(mut self) {
        if self.finished {
            return;
        }
        self.finished = true;
        if let Some(tx) = self.tx.take() {
            let _ = tx.try_send(Err(Error::Protocol("batch aborted by caller".to_string())));
            drop(tx);
        }
        if let Some(task) = self.task.take() {
            task.abort();
            let _ = task.await;
        }
        self.release_guard();
    }

    fn encode_row(&self, values: &[Value]) -> Result<Vec<u8>> {
        match self.format {
            Format::SqlValues => {
                let mut out = String::from("(");
                for (i, v) in values.iter().enumerate() {
                    if i > 0 {
                        out.push_str(", ");
                    }
                    out.push_str(&format_sql_literal(v)?);
                }
                out.push(')');
                Ok(out.into_bytes())
            }
            Format::Tsv => {
                let mut out = Vec::new();
                for (i, v) in values.iter().enumerate() {
                    if i > 0 {
                        out.push(b'\t');
                    }
                    out.extend_from_slice(&encode_tsv_cell(v)?);
                }
                Ok(out)
            }
            _ => unreachable!(),
        }
    }

    fn ensure_stream_started(&mut self) {
        if self.tx.is_some() {
            return;
        }
        let (tx, rx) = mpsc::channel::<Result<Bytes>>(CHANNEL_CAPACITY);
        let body = mpsc_to_byte_stream(rx);
        let req = InsertRequest {
            database: self.database.clone(),
            query: self.insert_query.clone(),
            params: BTreeMap::new(),
            session: self.session.clone(),
            timeout: self.timeout,
            headers: self.headers.clone(),
            body,
        };
        let transport = Arc::clone(&self.transport);
        let task = tokio::spawn(async move { transport.insert(req).await });
        if let Some(slot) = &self.abort_slot {
            *slot.lock().unwrap_or_else(|e| e.into_inner()) = Some(task.abort_handle());
        }
        self.tx = Some(tx);
        self.task = Some(task);
    }

    async fn flush_buffer(&mut self) -> Result<()> {
        if self.buf.is_empty() {
            return Ok(());
        }
        let chunk = Bytes::from(std::mem::take(&mut self.buf));
        self.rows_buffered = 0;
        let Some(tx) = self.tx.as_ref() else {
            return Err(Error::Protocol("batch stream not initialized".to_string()));
        };
        if tx.send(Ok(chunk)).await.is_err() {
            // Receiver dropped early (e.g. server returned HTTP 400/401/409). Surface task error.
            let res = self.await_task().await;
            self.finished = true;
            self.release_guard();
            return match res {
                Err(err) => Err(err),
                Ok(_) => Err(Error::Connection {
                    message: "batch HTTP stream closed unexpectedly".to_string(),
                    pre_connect: false,
                    source: None,
                }),
            };
        }
        Ok(())
    }

    async fn await_task(&mut self) -> Result<()> {
        let Some(task) = self.task.take() else {
            return Ok(());
        };
        if let Some(slot) = &self.abort_slot {
            let _ = slot.lock().unwrap_or_else(|e| e.into_inner()).take();
        }
        let res = task.await.map_err(|e| Error::Connection {
            message: format!("batch upload task failed: {e}"),
            pre_connect: false,
            source: None,
        })?;
        match res {
            Ok(in_tx) => {
                if let Some(cb) = &self.on_in_tx {
                    cb(in_tx, true);
                }
                Ok(())
            }
            Err(err) => {
                if let (Some(cb), Some(s)) = (&self.on_in_tx, err.as_server()) {
                    cb(s.in_transaction, false);
                }
                Err(err)
            }
        }
    }

    fn release_guard(&mut self) {
        if let Some(hook) = self.on_close.take() {
            hook();
        }
    }
}

impl Drop for Batch {
    fn drop(&mut self) {
        if !self.finished {
            self.finished = true;
            drop(self.tx.take());
            if let Some(task) = self.task.take() {
                task.abort();
            }
            self.release_guard();
        }
    }
}

fn mpsc_to_byte_stream(rx: mpsc::Receiver<Result<Bytes>>) -> ByteStream {
    struct ReceiverStream(mpsc::Receiver<Result<Bytes>>);
    impl Stream for ReceiverStream {
        type Item = Result<Bytes>;
        fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            self.0.poll_recv(cx)
        }
    }
    Box::pin(ReceiverStream(rx))
}
