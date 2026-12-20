//! Streaming O(1)-memory tabular cursor (`Rows`), typed [`Row`] accessors, and raw [`ExportStream`].

use std::collections::HashMap;
use std::sync::Arc;

use bytes::Bytes;
use std::pin::Pin;
use std::task::{Context, Poll};

use crate::error::{Error, Result};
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

/// Streaming raw byte cursor returned by `export_stream`.
pub struct ExportStream {
    stream: Option<ByteStream>,
    content_type: String,
    on_close: Option<OnCloseHook>,
}

impl std::fmt::Debug for ExportStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ExportStream")
            .field("content_type", &self.content_type)
            .field("closed", &self.stream.is_none())
            .finish()
    }
}

impl ExportStream {
    pub(crate) fn new(
        stream: ByteStream,
        content_type: String,
        on_close: Option<OnCloseHook>,
    ) -> Self {
        Self {
            stream: Some(stream),
            content_type,
            on_close,
        }
    }

    /// HTTP `Content-Type` header returned by CoordinatorDB.
    pub fn content_type(&self) -> &str {
        &self.content_type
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
    pub async fn collect_bytes(mut self) -> Result<Vec<u8>> {
        let mut out = Vec::new();
        while let Some(chunk) = self.next_chunk().await? {
            out.extend_from_slice(&chunk);
        }
        Ok(out)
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

impl Drop for ExportStream {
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

/// A single decoded row returned by [`Rows::next_row`].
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
        if let Some(&idx) = self.name_index.get(name) {
            return Ok(idx);
        }
        if let Some((idx, _)) = self
            .columns
            .iter()
            .enumerate()
            .find(|(_, c)| c.name.eq_ignore_ascii_case(name))
        {
            return Ok(idx);
        }
        Err(Error::Decode(format!("unknown column {name:?}")))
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

/// Streaming O(1)-memory tabular result cursor over `tsv_with_column_names_and_types`.
pub struct Rows {
    reader: TsvLineReader,
    columns: Arc<[ColumnType]>,
    name_index: Arc<HashMap<String, usize>>,
    raw_strings: bool,
    eof: bool,
    closed: bool,
    on_close: Option<OnCloseHook>,
}

impl std::fmt::Debug for Rows {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Rows")
            .field("columns", &self.columns.len())
            .field("eof", &self.eof)
            .field("closed", &self.closed)
            .finish()
    }
}

impl Rows {
    /// Parses the two header lines (`names`, `types`) of a `tsv_with_column_names_and_types` stream.
    ///
    /// Rejects non-TSV responses and non-empty headerless TSV (`text/tab-separated-values` without
    /// `header=present`) per `CLIENT_CONTRACT.md` §4.1.
    pub(crate) async fn from_stream(
        stream: ByteStream,
        content_type: &str,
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
                "query returned non-TSV content-type {content_type:?}; remove explicit FORMAT clause or use export_stream()"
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
                "query returned headerless TSV ({content_type:?}, first line {:?}); remove explicit FORMAT clause or use export_stream()",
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

    /// Collects all remaining rows into a `Vec<Row>`.
    pub async fn collect_all(mut self) -> Result<Vec<Row>> {
        let mut rows = Vec::new();
        while let Some(row) = self.next_row().await? {
            rows.push(row);
        }
        Ok(rows)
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

impl Drop for Rows {
    fn drop(&mut self) {
        if !self.closed {
            self.closed = true;
            if let Some(hook) = self.on_close.take() {
                hook();
            }
        }
    }
}
