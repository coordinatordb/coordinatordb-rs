//! Streaming O(1)-memory tabular cursor ([`QueryResult`]), typed [`Row`] accessors,
//! [`ExecResult`], [`InsertResult`], and raw streaming [`ExportResult`].

use std::collections::HashMap;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use futures_core::Stream;
use tokio::io::AsyncWriteExt;

use crate::error::{Error, Result};
use crate::transport::ResponseMeta;
use crate::tsv::{
    decode_cell, parse_data_line, parse_header_line, ByteStream, TsvLineReader,
    KEEP_ALIVE_DRAIN_LIMIT,
};
use crate::types::{
    ColumnType, CoordinatorDate, CoordinatorDateTime, CoordinatorTime, Decimal, Uuid, Value,
};

/// Optional callback invoked once when a streaming response closes or is dropped.
pub(crate) type OnCloseHook = Arc<dyn Fn() + Send + Sync>;

/// RAII guard that runs an [`OnCloseHook`] when dropped unless explicitly disarmed.
///
/// Ensures future cancellation mid-flight never leaks active session stream slots.
pub(crate) struct HookGuard(Option<OnCloseHook>);

impl HookGuard {
    pub(crate) fn new(hook: Option<OnCloseHook>) -> Self {
        Self(hook)
    }

    pub(crate) fn disarm(mut self) -> Option<OnCloseHook> {
        self.0.take()
    }
}

impl Drop for HookGuard {
    fn drop(&mut self) {
        if let Some(hook) = self.0.take() {
            hook();
        }
    }
}

/// Result returned by [`crate::Client::exec`], [`crate::Client::exec_with`], and [`crate::Executor::exec`] (`CLIENT_CONTRACT.md` §9.3).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecResult {
    /// Complete response metadata.
    pub meta: ResponseMeta,
    /// End-to-end execution duration.
    pub duration: Duration,
    /// Base URL of the responding CoordinatorDB node.
    pub endpoint: String,
    /// HTTP status code returned by the server (e.g. `200`).
    pub http_status: u16,
    /// Parsed `X-CoordinatorDB-In-Transaction` response header when present.
    pub in_transaction: Option<bool>,
}

impl ExecResult {
    /// Constructs an [`ExecResult`] from [`ResponseMeta`].
    pub fn from_meta(meta: ResponseMeta) -> Self {
        let duration = meta.duration;
        let endpoint = meta.endpoint.clone();
        let http_status = meta.http_status;
        let in_transaction = meta.in_transaction;
        Self {
            meta,
            duration,
            endpoint,
            http_status,
            in_transaction,
        }
    }

    /// Returns the response metadata.
    pub fn meta(&self) -> &ResponseMeta {
        &self.meta
    }
}

/// Result returned by [`crate::Client::insert`], [`crate::Client::insert_with`],
/// [`crate::Executor::insert`], and [`crate::Batch::send`] (`CLIENT_CONTRACT.md` §9.3).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InsertResult {
    /// Number of rows written (0 for raw pre-formatted byte/stream inserts where row count is unknown).
    pub rows_sent: u64,
    /// Number of streaming flush chunks / batches sent.
    pub batches: u64,
    /// End-to-end elapsed duration of the insert operation.
    pub duration: Duration,
    /// Base URL of the responding CoordinatorDB node.
    pub endpoint: String,
    /// Complete response metadata.
    pub meta: ResponseMeta,
}

impl InsertResult {
    /// Constructs an [`InsertResult`] from counts and [`ResponseMeta`].
    pub fn new(rows_sent: u64, batches: u64, meta: ResponseMeta) -> Self {
        let duration = meta.duration;
        let endpoint = meta.endpoint.clone();
        Self {
            rows_sent,
            batches,
            duration,
            endpoint,
            meta,
        }
    }

    /// Returns the response metadata.
    pub fn meta(&self) -> &ResponseMeta {
        &self.meta
    }
}

/// Streaming raw byte result returned by [`crate::Client::export`],
/// [`crate::Client::export_with`], and [`crate::Executor::export`] (`CLIENT_CONTRACT.md` §9.3).
///
/// Consume the stream lazily via [`ExportResult::next_chunk`] or [`ExportResult::into_stream`],
/// write directly to disk/sink via [`ExportResult::save_to`] / [`ExportResult::write_to`], or
/// buffer into memory via [`ExportResult::bytes`].
///
/// # Examples
///
/// ```no_run
/// use coordinatordb::{Client, Format};
///
/// # async fn example(db: &Client) -> coordinatordb::Result<()> {
/// let written = db
///     .with_read_only(true)
///     .export("SELECT * FROM events ORDER BY id", Format::Parquet)
///     .await?
///     .save_to("events.parquet")
///     .await?;
/// println!("wrote {written} bytes");
/// # Ok(())
/// # }
/// ```
pub struct ExportResult {
    stream: Option<ByteStream>,
    content_type: String,
    meta: ResponseMeta,
    on_close: Option<OnCloseHook>,
}

impl std::fmt::Debug for ExportResult {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ExportResult")
            .field("content_type", &self.content_type)
            .field("meta", &self.meta)
            .field("closed", &self.stream.is_none())
            .finish()
    }
}

impl ExportResult {
    pub(crate) fn new(
        stream: ByteStream,
        content_type: String,
        meta: ResponseMeta,
        on_close: Option<OnCloseHook>,
    ) -> Self {
        Self {
            stream: Some(stream),
            content_type,
            meta,
            on_close,
        }
    }

    /// HTTP `Content-Type` header returned by CoordinatorDB.
    pub fn content_type(&self) -> &str {
        &self.content_type
    }

    /// Returns response metadata (`endpoint`, `duration`, `http_status`, `in_transaction`).
    pub fn meta(&self) -> &ResponseMeta {
        &self.meta
    }

    /// Converts this export result into a raw [`ByteStream`], preserving any active session
    /// stream cleanup guard until the returned stream finishes or is dropped.
    pub fn into_stream(mut self) -> ByteStream {
        struct GuardedStream {
            inner: Option<ByteStream>,
            on_close: Option<OnCloseHook>,
        }
        impl Stream for GuardedStream {
            type Item = Result<Bytes>;
            fn poll_next(
                mut self: Pin<&mut Self>,
                cx: &mut Context<'_>,
            ) -> Poll<Option<Self::Item>> {
                let Some(inner) = self.inner.as_mut() else {
                    return Poll::Ready(None);
                };
                match inner.as_mut().poll_next(cx) {
                    Poll::Pending => Poll::Pending,
                    Poll::Ready(None) => {
                        self.inner = None;
                        if let Some(hook) = self.on_close.take() {
                            hook();
                        }
                        Poll::Ready(None)
                    }
                    Poll::Ready(Some(Err(e))) => {
                        self.inner = None;
                        if let Some(hook) = self.on_close.take() {
                            hook();
                        }
                        Poll::Ready(Some(Err(e)))
                    }
                    Poll::Ready(Some(Ok(b))) => Poll::Ready(Some(Ok(b))),
                }
            }
        }
        impl Drop for GuardedStream {
            fn drop(&mut self) {
                self.inner = None;
                if let Some(hook) = self.on_close.take() {
                    hook();
                }
            }
        }

        let inner = self.stream.take();
        let on_close = self.on_close.take();
        Box::pin(GuardedStream { inner, on_close })
    }

    /// Pulls the next byte chunk from the response stream.
    pub async fn next_chunk(&mut self) -> Result<Option<Bytes>> {
        let Some(stream) = self.stream.as_mut() else {
            return Ok(None);
        };
        let res = poll_next_bytes(stream).await;
        match &res {
            Ok(None) | Err(_) => self.finish_close(),
            Ok(Some(_)) => {}
        }
        res
    }

    /// Collects the entire remaining stream into memory, propagating any mid-stream error.
    pub async fn bytes(mut self) -> Result<Vec<u8>> {
        let mut out = Vec::new();
        while let Some(chunk) = self.next_chunk().await? {
            out.extend_from_slice(&chunk);
        }
        Ok(out)
    }

    /// Streams the exported payload directly to a local file in O(1) memory, returning total bytes written.
    pub async fn save_to(mut self, path: impl AsRef<Path>) -> Result<u64> {
        let mut file = tokio::fs::File::create(path).await?;
        let mut written = 0u64;
        while let Some(chunk) = self.next_chunk().await? {
            file.write_all(&chunk).await?;
            written += chunk.len() as u64;
        }
        file.flush().await?;
        Ok(written)
    }

    /// Streams the exported payload directly into an async writer in O(1) memory, returning total bytes written.
    pub async fn write_to<W: tokio::io::AsyncWrite + Unpin>(
        mut self,
        writer: &mut W,
    ) -> Result<u64> {
        let mut written = 0u64;
        while let Some(chunk) = self.next_chunk().await? {
            writer.write_all(&chunk).await?;
            written += chunk.len() as u64;
        }
        writer.flush().await?;
        Ok(written)
    }

    /// Closes the stream immediately and releases any owning session stream guard.
    pub fn close(&mut self) {
        self.finish_close();
    }

    fn finish_close(&mut self) {
        self.stream = None;
        if let Some(hook) = self.on_close.take() {
            hook();
        }
    }
}

impl Drop for ExportResult {
    fn drop(&mut self) {
        self.finish_close();
    }
}

/// Drains a [`ByteStream`] to EOF and propagates any mid-stream HTTP read error (`H-1`).
pub(crate) async fn drain_stream_checked(mut stream: ByteStream) -> Result<()> {
    while let Some(_chunk) = poll_next_bytes(&mut stream).await? {}
    Ok(())
}

async fn poll_next_bytes(stream: &mut ByteStream) -> Result<Option<Bytes>> {
    struct Next<'a>(&'a mut ByteStream);
    impl std::future::Future for Next<'_> {
        type Output = Result<Option<Bytes>>;
        fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
            match self.0.as_mut().poll_next(cx) {
                Poll::Pending => Poll::Pending,
                Poll::Ready(None) => Poll::Ready(Ok(None)),
                Poll::Ready(Some(Ok(b))) => Poll::Ready(Ok(Some(b))),
                Poll::Ready(Some(Err(e))) => Poll::Ready(Err(e)),
            }
        }
    }
    Next(stream).await
}

/// Column selector accepted by [`QueryResult::column`] (0-based index or column name).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColumnRef<'a> {
    /// 0-based column index.
    Index(usize),
    /// Column name (exact match, falling back to ASCII case-insensitive match).
    Name(&'a str),
}

/// Conversion trait allowing [`QueryResult::column`] to accept either `usize` or `&str`/`&String`.
pub trait IntoColumnRef<'a> {
    /// Converts `self` into a [`ColumnRef`].
    fn into_column_ref(self) -> ColumnRef<'a>;
}

impl<'a> IntoColumnRef<'a> for ColumnRef<'a> {
    fn into_column_ref(self) -> ColumnRef<'a> {
        self
    }
}

impl<'a> IntoColumnRef<'a> for usize {
    fn into_column_ref(self) -> ColumnRef<'a> {
        ColumnRef::Index(self)
    }
}

impl<'a> IntoColumnRef<'a> for &'a str {
    fn into_column_ref(self) -> ColumnRef<'a> {
        ColumnRef::Name(self)
    }
}

impl<'a> IntoColumnRef<'a> for &'a String {
    fn into_column_ref(self) -> ColumnRef<'a> {
        ColumnRef::Name(self.as_str())
    }
}

/// A single decoded row returned by [`QueryResult`].
#[derive(Debug, Clone)]
pub struct Row {
    columns: Arc<[ColumnType]>,
    name_index: Arc<HashMap<String, usize>>,
    raw_cells: Vec<Option<Vec<u8>>>,
    values: Vec<Value>,
}

impl Row {
    /// Returns the number of columns in this row.
    pub fn len(&self) -> usize {
        self.values.len()
    }

    /// Returns `true` if the row has zero columns.
    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }

    /// Returns column metadata slice.
    pub fn columns(&self) -> &[ColumnType] {
        &self.columns
    }

    /// Returns all decoded [`Value`]s in column order.
    pub fn values(&self) -> &[Value] {
        &self.values
    }

    /// Looks up a column index by exact name (falling back to ASCII case-insensitive match).
    pub fn column_index(&self, name: &str) -> Result<usize> {
        resolve_column_index(&self.columns, &self.name_index, ColumnRef::Name(name))
    }

    /// Returns the decoded [`Value`] at `index`.
    pub fn get_value(&self, index: usize) -> Result<&Value> {
        self.values
            .get(index)
            .ok_or_else(|| Error::Decode(format!("column index {index} out of bounds")))
    }

    /// Returns the decoded [`Value`] for column `name`.
    pub fn get_value_by_name(&self, name: &str) -> Result<&Value> {
        let idx = self.column_index(name)?;
        self.get_value(idx)
    }

    /// Returns lossless raw unescaped cell bytes (`None` for SQL `NULL`).
    ///
    /// Preserves arbitrary `0x00` and non-UTF-8 bytes for `String`/`FixedString` columns.
    pub fn get_raw_bytes(&self, index: usize) -> Result<Option<&[u8]>> {
        self.raw_cells
            .get(index)
            .map(|opt| opt.as_deref())
            .ok_or_else(|| Error::Decode(format!("column index {index} out of bounds")))
    }

    /// Returns lossless raw unescaped cell bytes by column name.
    pub fn get_raw_bytes_by_name(&self, name: &str) -> Result<Option<&[u8]>> {
        let idx = self.column_index(name)?;
        self.get_raw_bytes(idx)
    }

    /// Extracts a typed Rust value at column `index` via [`FromValue`].
    pub fn get<T: FromValue>(&self, index: usize) -> Result<T> {
        let val = self.get_value(index)?;
        T::from_value(val, self.raw_cells.get(index).and_then(|o| o.as_deref()))
    }

    /// Extracts a typed Rust value by column `name` via [`FromValue`].
    pub fn get_by_name<T: FromValue>(&self, name: &str) -> Result<T> {
        let idx = self.column_index(name)?;
        self.get(idx)
    }

    /// Deserializes this row into any `serde::de::DeserializeOwned` struct or type
    /// (available when the `serde` Cargo feature is enabled, which is on by default).
    #[cfg(feature = "serde")]
    pub fn deserialize<T: serde::de::DeserializeOwned>(&self) -> Result<T> {
        let mut map = serde_json::Map::with_capacity(self.columns.len());
        for (col, val) in self.columns.iter().zip(self.values.iter()) {
            map.insert(col.name.clone(), value_to_json(val)?);
        }
        serde_json::from_value(serde_json::Value::Object(map))
            .map_err(|e| Error::Decode(format!("failed deserializing row: {e}")))
    }
}

/// Zero-dependency trait for hydrating a strongly-typed Rust value from a [`Row`].
///
/// Always available regardless of Cargo features (including `--no-default-features`). Use with
/// [`QueryResult::all_from_row`], [`QueryResult::one_from_row`], and
/// [`QueryResult::first_from_row`].
///
/// # Examples
///
/// ```no_run
/// use coordinatordb::{Client, FromRow, Result, Row};
///
/// struct User {
///     id: u64,
///     name: String,
/// }
///
/// impl FromRow for User {
///     fn from_row(row: &Row) -> Result<Self> {
///         Ok(Self {
///             id: row.get_by_name("id")?,
///             name: row.get_by_name("name")?,
///         })
///     }
/// }
///
/// # async fn example(db: &Client) -> Result<()> {
/// let users: Vec<User> = db
///     .query("SELECT id, name FROM users")
///     .await?
///     .all_from_row()
///     .await?;
/// println!("loaded {} users", users.len());
/// # Ok(())
/// # }
/// ```
pub trait FromRow: Sized {
    /// Converts a [`Row`] into `Self`.
    fn from_row(row: &Row) -> Result<Self>;
}

impl FromRow for Row {
    fn from_row(row: &Row) -> Result<Self> {
        Ok(row.clone())
    }
}

#[cfg(feature = "serde")]
fn value_to_json(val: &Value) -> Result<serde_json::Value> {
    use serde_json::{Map, Number, Value as JsonValue};

    Ok(match val {
        Value::Null => JsonValue::Null,
        Value::Bool(b) => JsonValue::Bool(*b),
        Value::Int(i) => JsonValue::Number(Number::from(*i)),
        Value::Uint(u) => JsonValue::Number(Number::from(*u)),
        Value::Int128(i) => JsonValue::String(i.to_string()),
        Value::Uint128(u) => JsonValue::String(u.to_string()),
        Value::BigInt(s) => JsonValue::String(s.clone()),
        Value::Float32(f) => Number::from_f64(f64::from(*f))
            .map(JsonValue::Number)
            .unwrap_or(JsonValue::Null),
        Value::Float64(f) => Number::from_f64(*f)
            .map(JsonValue::Number)
            .unwrap_or(JsonValue::Null),
        Value::Decimal(d) => JsonValue::String(d.as_str().to_string()),
        Value::String(s) => JsonValue::String(s.clone()),
        Value::Bytes(b) => JsonValue::Array(
            b.iter()
                .map(|&byte| JsonValue::Number(Number::from(byte)))
                .collect(),
        ),
        Value::Date(d) => JsonValue::String(d.to_string()),
        Value::Time(t) => JsonValue::String(t.as_str().to_string()),
        Value::DateTime(dt) => JsonValue::String(dt.as_str().to_string()),
        Value::Uuid(u) => JsonValue::String(u.to_string()),
        Value::Array(items) | Value::Tuple(items) => {
            let mut arr = Vec::with_capacity(items.len());
            for item in items {
                arr.push(value_to_json(item)?);
            }
            JsonValue::Array(arr)
        }
        Value::Map(pairs) => {
            let mut map = Map::with_capacity(pairs.len());
            for (k, v) in pairs {
                let key = map_key_to_string(k);
                map.insert(key, value_to_json(v)?);
            }
            JsonValue::Object(map)
        }
        Value::Json(raw) => serde_json::from_str::<JsonValue>(raw)
            .unwrap_or_else(|_| JsonValue::String(raw.clone())),
    })
}

#[cfg(feature = "serde")]
fn map_key_to_string(key: &Value) -> String {
    match key {
        Value::Null => "null".to_string(),
        Value::Bool(b) => b.to_string(),
        Value::Int(i) => i.to_string(),
        Value::Uint(u) => u.to_string(),
        Value::Int128(i) => i.to_string(),
        Value::Uint128(u) => u.to_string(),
        Value::BigInt(s) | Value::String(s) | Value::Json(s) => s.clone(),
        Value::Float32(f) => f.to_string(),
        Value::Float64(f) => f.to_string(),
        Value::Decimal(d) => d.as_str().to_string(),
        Value::Bytes(b) => String::from_utf8_lossy(b).into_owned(),
        Value::Date(d) => d.to_string(),
        Value::Time(t) => t.as_str().to_string(),
        Value::DateTime(dt) => dt.as_str().to_string(),
        Value::Uuid(u) => u.to_string(),
        other => format!("{other:?}"),
    }
}

fn resolve_column_index(
    columns: &[ColumnType],
    name_index: &HashMap<String, usize>,
    col: ColumnRef<'_>,
) -> Result<usize> {
    match col {
        ColumnRef::Index(idx) => {
            if idx < columns.len() {
                Ok(idx)
            } else {
                Err(Error::Decode(format!("column index {idx} out of bounds")))
            }
        }
        ColumnRef::Name(name) => {
            if let Some(&idx) = name_index.get(name) {
                return Ok(idx);
            }
            if let Some((idx, _)) = columns
                .iter()
                .enumerate()
                .find(|(_, c)| c.name.eq_ignore_ascii_case(name))
            {
                return Ok(idx);
            }
            Err(Error::Decode(format!("unknown column {name:?}")))
        }
    }
}

/// Conversion trait for extracting strongly-typed values from a [`Row`] cell.
pub trait FromValue: Sized {
    /// Converts a decoded [`Value`] (and optional raw unescaped bytes) into `Self`.
    fn from_value(value: &Value, raw_bytes: Option<&[u8]>) -> Result<Self>;
}

impl FromValue for Value {
    fn from_value(value: &Value, _raw: Option<&[u8]>) -> Result<Self> {
        Ok(value.clone())
    }
}

impl<T: FromValue> FromValue for Option<T> {
    fn from_value(value: &Value, raw: Option<&[u8]>) -> Result<Self> {
        if value.is_null() {
            Ok(None)
        } else {
            T::from_value(value, raw).map(Some)
        }
    }
}

impl FromValue for bool {
    fn from_value(value: &Value, _raw: Option<&[u8]>) -> Result<Self> {
        match value {
            Value::Bool(b) => Ok(*b),
            Value::Int(i) => Ok(*i != 0),
            Value::Uint(u) => Ok(*u != 0),
            other => Err(Error::Decode(format!("expected Bool, got {other:?}"))),
        }
    }
}

impl FromValue for i64 {
    fn from_value(value: &Value, _raw: Option<&[u8]>) -> Result<Self> {
        match value {
            Value::Int(v) => Ok(*v),
            Value::Uint(v) => {
                i64::try_from(*v).map_err(|_| Error::Decode(format!("UInt64 {v} overflows i64")))
            }
            Value::Int128(v) => {
                i64::try_from(*v).map_err(|_| Error::Decode(format!("Int128 {v} overflows i64")))
            }
            other => Err(Error::Decode(format!("expected i64, got {other:?}"))),
        }
    }
}

impl FromValue for i32 {
    fn from_value(value: &Value, raw: Option<&[u8]>) -> Result<Self> {
        let v = i64::from_value(value, raw)?;
        i32::try_from(v).map_err(|_| Error::Decode(format!("integer {v} overflows i32")))
    }
}

impl FromValue for i16 {
    fn from_value(value: &Value, raw: Option<&[u8]>) -> Result<Self> {
        let v = i64::from_value(value, raw)?;
        i16::try_from(v).map_err(|_| Error::Decode(format!("integer {v} overflows i16")))
    }
}

impl FromValue for i8 {
    fn from_value(value: &Value, raw: Option<&[u8]>) -> Result<Self> {
        let v = i64::from_value(value, raw)?;
        i8::try_from(v).map_err(|_| Error::Decode(format!("integer {v} overflows i8")))
    }
}

impl FromValue for u64 {
    fn from_value(value: &Value, _raw: Option<&[u8]>) -> Result<Self> {
        match value {
            Value::Uint(v) => Ok(*v),
            Value::Int(v) => u64::try_from(*v)
                .map_err(|_| Error::Decode(format!("Int64 {v} cannot convert to u64"))),
            Value::Uint128(v) => {
                u64::try_from(*v).map_err(|_| Error::Decode(format!("UInt128 {v} overflows u64")))
            }
            other => Err(Error::Decode(format!("expected u64, got {other:?}"))),
        }
    }
}

impl FromValue for u32 {
    fn from_value(value: &Value, raw: Option<&[u8]>) -> Result<Self> {
        let v = u64::from_value(value, raw)?;
        u32::try_from(v).map_err(|_| Error::Decode(format!("integer {v} overflows u32")))
    }
}

impl FromValue for u16 {
    fn from_value(value: &Value, raw: Option<&[u8]>) -> Result<Self> {
        let v = u64::from_value(value, raw)?;
        u16::try_from(v).map_err(|_| Error::Decode(format!("integer {v} overflows u16")))
    }
}

impl FromValue for u8 {
    fn from_value(value: &Value, raw: Option<&[u8]>) -> Result<Self> {
        let v = u64::from_value(value, raw)?;
        u8::try_from(v).map_err(|_| Error::Decode(format!("integer {v} overflows u8")))
    }
}

impl FromValue for i128 {
    fn from_value(value: &Value, _raw: Option<&[u8]>) -> Result<Self> {
        match value {
            Value::Int128(v) => Ok(*v),
            Value::Int(v) => Ok(i128::from(*v)),
            Value::Uint(v) => Ok(i128::from(*v)),
            Value::Uint128(v) => {
                i128::try_from(*v).map_err(|_| Error::Decode(format!("UInt128 {v} overflows i128")))
            }
            other => Err(Error::Decode(format!("expected i128, got {other:?}"))),
        }
    }
}

impl FromValue for u128 {
    fn from_value(value: &Value, _raw: Option<&[u8]>) -> Result<Self> {
        match value {
            Value::Uint128(v) => Ok(*v),
            Value::Uint(v) => Ok(u128::from(*v)),
            Value::Int(v) => u128::try_from(*v)
                .map_err(|_| Error::Decode(format!("Int64 {v} cannot convert to u128"))),
            other => Err(Error::Decode(format!("expected u128, got {other:?}"))),
        }
    }
}

impl FromValue for f64 {
    fn from_value(value: &Value, _raw: Option<&[u8]>) -> Result<Self> {
        match value {
            Value::Float64(v) => Ok(*v),
            Value::Float32(v) => Ok(f64::from(*v)),
            Value::Int(v) => Ok(*v as f64),
            Value::Uint(v) => Ok(*v as f64),
            other => Err(Error::Decode(format!("expected f64, got {other:?}"))),
        }
    }
}

impl FromValue for f32 {
    fn from_value(value: &Value, _raw: Option<&[u8]>) -> Result<Self> {
        match value {
            Value::Float32(v) => Ok(*v),
            Value::Float64(v) => Ok(*v as f32),
            other => Err(Error::Decode(format!("expected f32, got {other:?}"))),
        }
    }
}

impl FromValue for Decimal {
    fn from_value(value: &Value, _raw: Option<&[u8]>) -> Result<Self> {
        match value {
            Value::Decimal(d) => Ok(d.clone()),
            Value::String(s) => Decimal::parse(s),
            Value::Int(v) => Decimal::parse(&v.to_string()),
            Value::Uint(v) => Decimal::parse(&v.to_string()),
            other => Err(Error::Decode(format!("expected Decimal, got {other:?}"))),
        }
    }
}

impl FromValue for String {
    fn from_value(value: &Value, raw: Option<&[u8]>) -> Result<Self> {
        match value {
            Value::String(s) | Value::Json(s) | Value::BigInt(s) => Ok(s.clone()),
            Value::Decimal(d) => Ok(d.as_str().to_string()),
            Value::Date(d) => Ok(d.to_string()),
            Value::Time(t) => Ok(t.as_str().to_string()),
            Value::DateTime(dt) => Ok(dt.as_str().to_string()),
            Value::Uuid(u) => Ok(u.to_string()),
            Value::Bytes(b) => String::from_utf8(b.clone())
                .map_err(|e| Error::Decode(format!("non-UTF-8 bytes in String column: {e}"))),
            Value::Null => Err(Error::Decode(
                "cannot decode NULL as String (use Option<String>)".into(),
            )),
            _ => match raw {
                Some(b) => Ok(String::from_utf8_lossy(b).into_owned()),
                None => Err(Error::Decode(format!("cannot convert {value:?} to String"))),
            },
        }
    }
}

impl FromValue for Vec<u8> {
    fn from_value(value: &Value, raw: Option<&[u8]>) -> Result<Self> {
        if value.is_null() {
            return Err(Error::Decode(
                "cannot decode NULL as Vec<u8> (use Option<Vec<u8>>)".into(),
            ));
        }
        if let Some(b) = raw {
            return Ok(b.to_vec());
        }
        match value {
            Value::Bytes(b) => Ok(b.clone()),
            Value::String(s) => Ok(s.as_bytes().to_vec()),
            other => Err(Error::Decode(format!("expected bytes, got {other:?}"))),
        }
    }
}

impl FromValue for CoordinatorDate {
    fn from_value(value: &Value, _raw: Option<&[u8]>) -> Result<Self> {
        match value {
            Value::Date(d) => Ok(*d),
            Value::String(s) => CoordinatorDate::parse(s),
            other => Err(Error::Decode(format!("expected Date, got {other:?}"))),
        }
    }
}

impl FromValue for CoordinatorTime {
    fn from_value(value: &Value, _raw: Option<&[u8]>) -> Result<Self> {
        match value {
            Value::Time(t) => Ok(t.clone()),
            Value::String(s) => CoordinatorTime::parse(s),
            other => Err(Error::Decode(format!("expected Time, got {other:?}"))),
        }
    }
}

impl FromValue for CoordinatorDateTime {
    fn from_value(value: &Value, _raw: Option<&[u8]>) -> Result<Self> {
        match value {
            Value::DateTime(dt) => Ok(dt.clone()),
            Value::String(s) => CoordinatorDateTime::parse(s),
            other => Err(Error::Decode(format!("expected DateTime, got {other:?}"))),
        }
    }
}

impl FromValue for Uuid {
    fn from_value(value: &Value, _raw: Option<&[u8]>) -> Result<Self> {
        match value {
            Value::Uuid(u) => Ok(*u),
            Value::String(s) => Uuid::parse(s),
            other => Err(Error::Decode(format!("expected UUID, got {other:?}"))),
        }
    }
}

/// Streaming O(1)-memory tabular result cursor over `tsv_with_column_names_and_types`
/// (`CLIENT_CONTRACT.md` §9.4).
///
/// Stream rows incrementally with [`QueryResult::next_row`], or collect them with
/// [`QueryResult::all`], [`QueryResult::one`], [`QueryResult::first`], [`QueryResult::scalar`],
/// [`QueryResult::column`], or [`QueryResult::all_from_row`].
///
/// # Examples
///
/// ```no_run
/// use coordinatordb::Client;
///
/// # async fn example(db: &Client) -> coordinatordb::Result<()> {
/// let mut rows = db.query("SELECT id, name FROM users ORDER BY id").await?;
/// while let Some(row) = rows.next_row().await? {
///     let id: u64 = row.get_by_name("id")?;
///     let name: String = row.get_by_name("name")?;
///     println!("{id}: {name}");
/// }
/// # Ok(())
/// # }
/// ```
pub struct QueryResult {
    reader: TsvLineReader,
    columns: Arc<[ColumnType]>,
    name_index: Arc<HashMap<String, usize>>,
    meta: ResponseMeta,
    raw_strings: bool,
    eof: bool,
    closed: bool,
    on_close: Option<OnCloseHook>,
}

impl std::fmt::Debug for QueryResult {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("QueryResult")
            .field("columns", &self.columns.len())
            .field("meta", &self.meta)
            .field("eof", &self.eof)
            .field("closed", &self.closed)
            .finish()
    }
}

impl QueryResult {
    /// Parses the two header lines (`names`, `types`) of a `tsv_with_column_names_and_types` stream.
    ///
    /// Rejects non-TSV responses and non-empty headerless TSV (`text/tab-separated-values` without
    /// `header=present`) per `CLIENT_CONTRACT.md` §4.1.
    pub(crate) async fn from_stream(
        stream: ByteStream,
        content_type: &str,
        meta: ResponseMeta,
        raw_strings: bool,
        on_close: Option<OnCloseHook>,
    ) -> Result<Self> {
        let guard = HookGuard::new(on_close);
        let mut reader = TsvLineReader::new(stream);
        let ct_lower = content_type.to_ascii_lowercase();
        let has_ct = !ct_lower.trim().is_empty();
        let is_tsv = ct_lower.contains("text/tab-separated-values");

        if has_ct && !is_tsv {
            reader.close(0).await;
            return Err(Error::Protocol(format!(
                "query returned non-TSV content-type {content_type:?}; remove explicit FORMAT clause or use export()"
            )));
        }

        let is_headerless_tsv = has_ct && is_tsv && !ct_lower.contains("header=present");

        let name_line = match reader.read_line().await {
            Ok(Some(line)) => line,
            Ok(None) => {
                reader.close(0).await;
                drop(guard);
                return Ok(Self {
                    reader,
                    columns: Arc::from([]),
                    name_index: Arc::new(HashMap::new()),
                    meta,
                    raw_strings,
                    eof: true,
                    closed: true,
                    on_close: None,
                });
            }
            Err(err) => {
                reader.close(0).await;
                return Err(err);
            }
        };

        if is_headerless_tsv {
            reader.close(0).await;
            return Err(Error::Protocol(format!(
                "query returned headerless TSV ({content_type:?}, first line {:?}); remove explicit FORMAT clause or use export()",
                String::from_utf8_lossy(&name_line)
            )));
        }

        let type_line = match reader.read_line().await {
            Ok(Some(line)) => line,
            Ok(None) => {
                reader.close(0).await;
                return Err(Error::Protocol(
                    "unexpected EOF while reading CoordinatorDB column types header".to_string(),
                ));
            }
            Err(err) => {
                reader.close(0).await;
                return Err(err);
            }
        };

        let names = parse_header_line(&name_line);
        let raw_types = parse_header_line(&type_line);
        if raw_types.len() != names.len() {
            reader.close(0).await;
            return Err(Error::Protocol(format!(
                "mismatched TSV header column count: {} names vs {} types",
                names.len(),
                raw_types.len()
            )));
        }
        let mut cols = Vec::with_capacity(names.len());
        let mut name_index = HashMap::with_capacity(names.len());
        for (idx, name) in names.into_iter().enumerate() {
            let raw_ty = raw_types.get(idx).map(String::as_str).unwrap_or("String");
            name_index.entry(name.clone()).or_insert(idx);
            cols.push(ColumnType::parse(name, raw_ty));
        }

        Ok(Self {
            reader,
            columns: Arc::from(cols),
            name_index: Arc::new(name_index),
            meta,
            raw_strings,
            eof: false,
            closed: false,
            on_close: guard.disarm(),
        })
    }

    /// Returns parsed column metadata in order.
    pub fn column_types(&self) -> &[ColumnType] {
        &self.columns
    }

    /// Returns column names in order.
    pub fn columns(&self) -> Vec<&str> {
        self.columns.iter().map(|c| c.name.as_str()).collect()
    }

    /// Returns response metadata (`endpoint`, `duration`, `http_status`, `in_transaction`).
    pub fn meta(&self) -> &ResponseMeta {
        &self.meta
    }

    /// Reads and decodes the next row in O(1) memory, returning `Ok(None)` at EOF.
    pub async fn next_row(&mut self) -> Result<Option<Row>> {
        if self.eof || self.closed {
            return Ok(None);
        }
        match self.reader.read_line().await {
            Ok(Some(line)) => {
                let raw_cells = parse_data_line(&line, &self.columns)?;
                let mut values = Vec::with_capacity(self.columns.len());
                for (cell, col) in raw_cells.iter().zip(self.columns.iter()) {
                    values.push(decode_cell(cell.as_deref(), col, self.raw_strings)?);
                }
                Ok(Some(Row {
                    columns: Arc::clone(&self.columns),
                    name_index: Arc::clone(&self.name_index),
                    raw_cells,
                    values,
                }))
            }
            Ok(None) => {
                self.eof = true;
                self.close().await;
                Ok(None)
            }
            Err(err) => {
                self.eof = true;
                self.close().await;
                Err(err)
            }
        }
    }

    /// Collects all remaining rows into a `Vec<Row>` and closes the cursor.
    pub async fn all(mut self) -> Result<Vec<Row>> {
        let mut rows = Vec::new();
        while let Some(row) = self.next_row().await? {
            rows.push(row);
        }
        self.close().await;
        Ok(rows)
    }

    /// Expects **exactly 1** remaining row; returns [`Error::NoRows`] if 0 rows or
    /// [`Error::TooManyRows`] if >1 row, always closing the cursor cleanly.
    pub async fn one(mut self) -> Result<Row> {
        let first = self.next_row().await?;
        let Some(row) = first else {
            self.close().await;
            return Err(Error::NoRows);
        };
        let second = self.next_row().await?;
        self.close().await;
        if second.is_some() {
            return Err(Error::TooManyRows);
        }
        Ok(row)
    }

    /// Returns the first remaining row, or `Ok(None)` when 0 rows remain, always closing the cursor.
    pub async fn first(mut self) -> Result<Option<Row>> {
        let first = self.next_row().await?;
        self.close().await;
        Ok(first)
    }

    /// Collects all remaining rows mapped via [`FromRow`] and closes the cursor.
    pub async fn all_from_row<T: FromRow>(mut self) -> Result<Vec<T>> {
        let mut out = Vec::new();
        while let Some(row) = self.next_row().await? {
            match T::from_row(&row) {
                Ok(item) => out.push(item),
                Err(err) => {
                    self.close().await;
                    return Err(err);
                }
            }
        }
        self.close().await;
        Ok(out)
    }

    /// Expects **exactly 1** remaining row and maps it via [`FromRow`]; returns [`Error::NoRows`]
    /// if 0 rows or [`Error::TooManyRows`] if >1 row, always closing the cursor cleanly.
    pub async fn one_from_row<T: FromRow>(self) -> Result<T> {
        let row = self.one().await?;
        T::from_row(&row)
    }

    /// Returns the first remaining row mapped via [`FromRow`], or `Ok(None)` when 0 rows remain.
    pub async fn first_from_row<T: FromRow>(self) -> Result<Option<T>> {
        match self.first().await? {
            Some(row) => Ok(Some(T::from_row(&row)?)),
            None => Ok(None),
        }
    }

    /// Collects all remaining rows deserialized via `serde` into `Vec<T>` and closes the cursor.
    #[cfg(feature = "serde")]
    pub async fn all_as<T: serde::de::DeserializeOwned>(mut self) -> Result<Vec<T>> {
        let mut out = Vec::new();
        while let Some(row) = self.next_row().await? {
            match row.deserialize::<T>() {
                Ok(item) => out.push(item),
                Err(err) => {
                    self.close().await;
                    return Err(err);
                }
            }
        }
        self.close().await;
        Ok(out)
    }

    /// Expects **exactly 1** remaining row and deserializes it via `serde` into `T`; returns
    /// [`Error::NoRows`] if 0 rows or [`Error::TooManyRows`] if >1 row.
    #[cfg(feature = "serde")]
    pub async fn one_as<T: serde::de::DeserializeOwned>(self) -> Result<T> {
        let row = self.one().await?;
        row.deserialize::<T>()
    }

    /// Returns the first remaining row deserialized via `serde` into `T`, or `Ok(None)` when 0 rows remain.
    #[cfg(feature = "serde")]
    pub async fn first_as<T: serde::de::DeserializeOwned>(self) -> Result<Option<T>> {
        match self.first().await? {
            Some(row) => Ok(Some(row.deserialize::<T>()?)),
            None => Ok(None),
        }
    }

    /// Extracts column 0 of the single/first row via [`FromValue`], failing with [`Error::NoRows`]
    /// if 0 rows remain, always closing the cursor cleanly.
    pub async fn scalar<T: FromValue>(mut self) -> Result<T> {
        let first = self.next_row().await?;
        self.close().await;
        match first {
            Some(row) => row.get::<T>(0),
            None => Err(Error::NoRows),
        }
    }

    /// Collects all values of a single column by 0-based index (`usize`) or column name (`&str`).
    pub async fn column<'a, T: FromValue>(mut self, col: impl IntoColumnRef<'a>) -> Result<Vec<T>> {
        let col_ref = col.into_column_ref();
        if self.columns.is_empty() && self.eof {
            self.close().await;
            return Ok(Vec::new());
        }
        let idx = match resolve_column_index(&self.columns, &self.name_index, col_ref) {
            Ok(i) => i,
            Err(err) => {
                self.close().await;
                return Err(err);
            }
        };
        let mut out = Vec::new();
        while let Some(row) = self.next_row().await? {
            match row.get::<T>(idx) {
                Ok(v) => out.push(v),
                Err(err) => {
                    self.close().await;
                    return Err(err);
                }
            }
        }
        self.close().await;
        Ok(out)
    }

    /// Closes the cursor, draining up to 512 unread bytes for HTTP/1.1 keep-alive reuse
    /// and releasing any owning stateful session guard.
    pub async fn close(&mut self) {
        if self.closed {
            return;
        }
        let was_eof = self.eof;
        self.closed = true;
        self.eof = true;
        let drain_limit = if was_eof { 0 } else { KEEP_ALIVE_DRAIN_LIMIT };
        self.reader.close(drain_limit).await;
        if let Some(hook) = self.on_close.take() {
            hook();
        }
    }
}

impl Drop for QueryResult {
    fn drop(&mut self) {
        if !self.closed {
            self.closed = true;
            if let Some(hook) = self.on_close.take() {
                hook();
            }
        }
    }
}
