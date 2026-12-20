//! Exact byte-accurate TSV streaming parser and encoder mirroring
//! `database/crates/coordinator-output/src/tsv.rs`.
//!
//! All framing operates on raw bytes (`0x0A` line delimiter, optional trailing `0x0D` strip,
//! `0x09` field delimiter) so arbitrary binary and non-UTF-8 bytes in `String`/`FixedString`
//! columns are preserved losslessly.

use bytes::Bytes;
use futures_core::Stream;
use std::pin::Pin;
use std::task::{Context, Poll};

use crate::error::{Error, Result};
use crate::sql::format_http_param;
use crate::types::{
    ColumnType, CoordinatorDate, CoordinatorDateTime, CoordinatorTime, Decimal, Uuid, Value,
};

/// Maximum trailing unread bytes drained on close so HTTP/1.1 keep-alive connections
/// can return cleanly to the pool without blocking on giant abandoned streams.
pub const KEEP_ALIVE_DRAIN_LIMIT: usize = 512;

/// Boxed async byte-chunk stream returned by transports.
pub type ByteStream = Pin<Box<dyn Stream<Item = Result<Bytes>> + Send + 'static>>;

/// Streaming byte-accurate line reader splitting strictly on `0x0A` (`\n`).
///
/// Preserves bare `\r` inside fields and arbitrary non-UTF-8 byte sequences.
pub struct TsvLineReader {
    stream: Option<ByteStream>,
    buf: Vec<u8>,
    pos: usize,
    eof: bool,
}

impl std::fmt::Debug for TsvLineReader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TsvLineReader")
            .field("buffered_bytes", &(self.buf.len().saturating_sub(self.pos)))
            .field("eof", &self.eof)
            .finish()
    }
}

impl TsvLineReader {
    /// Wraps an async chunk stream.
    pub fn new(stream: ByteStream) -> Self {
        Self {
            stream: Some(stream),
            buf: Vec::with_capacity(8192),
            pos: 0,
            eof: false,
        }
    }

    /// Reads the next line split strictly on `0x0A` (`\n`), stripping a single optional trailing `0x0D` (`\r`).
    /// Returns `Ok(None)` at clean EOF.
    pub async fn read_line(&mut self) -> Result<Option<Vec<u8>>> {
        loop {
            if let Some(rel_nl) = self.buf[self.pos..].iter().position(|&b| b == b'\n') {
                let end = self.pos + rel_nl;
                let line_end = if end > self.pos && self.buf[end - 1] == b'\r' {
                    end - 1
                } else {
                    end
                };
                let line = self.buf[self.pos..line_end].to_vec();
                self.pos = end + 1;
                if self.pos >= self.buf.len() {
                    self.buf.clear();
                    self.pos = 0;
                } else if self.pos > 65536 {
                    self.buf.drain(..self.pos);
                    self.pos = 0;
                }
                return Ok(Some(line));
            }

            if self.eof {
                if self.pos < self.buf.len() {
                    let mut end = self.buf.len();
                    if end > self.pos && self.buf[end - 1] == b'\r' {
                        end -= 1;
                    }
                    let line = self.buf[self.pos..end].to_vec();
                    self.buf.clear();
                    self.pos = 0;
                    return Ok(Some(line));
                }
                return Ok(None);
            }

            match self.pull_chunk().await? {
                Some(chunk) => {
                    if !chunk.is_empty() {
                        if self.pos > 0 && self.pos >= self.buf.len() {
                            self.buf.clear();
                            self.pos = 0;
                        }
                        self.buf.extend_from_slice(&chunk);
                    }
                }
                None => {
                    self.eof = true;
                }
            }
        }
    }

    /// Best-effort drains up to `max_drain` bytes and drops the underlying stream.
    pub async fn close(&mut self, max_drain: usize) {
        let mut drained = self.buf.len().saturating_sub(self.pos);
        while !self.eof && drained < max_drain {
            match self.pull_chunk().await {
                Ok(Some(chunk)) => {
                    drained = drained.saturating_add(chunk.len());
                }
                Ok(None) | Err(_) => {
                    self.eof = true;
                    break;
                }
            }
        }
        self.stream = None;
        self.buf.clear();
        self.pos = 0;
        self.eof = true;
    }

    async fn pull_chunk(&mut self) -> Result<Option<Bytes>> {
        let Some(stream) = self.stream.as_mut() else {
            return Ok(None);
        };
        futures_poll_next(stream).await
    }
}

async fn futures_poll_next(stream: &mut ByteStream) -> Result<Option<Bytes>> {
    struct NextChunk<'a>(&'a mut ByteStream);
    impl std::future::Future for NextChunk<'_> {
        type Output = Result<Option<Bytes>>;
        fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
            match self.0.as_mut().poll_next(cx) {
                Poll::Pending => Poll::Pending,
                Poll::Ready(None) => Poll::Ready(Ok(None)),
                Poll::Ready(Some(Ok(bytes))) => Poll::Ready(Ok(Some(bytes))),
                Poll::Ready(Some(Err(err))) => Poll::Ready(Err(err)),
            }
        }
    }
    NextChunk(stream).await
}

/// Unescapes a raw TSV byte cell according to `coordinator-output/src/tsv.rs`.
///
/// Single-quote `\'` is unescaped ONLY when `unescape_single_quote` is `true`
/// (header lines and columns whose unwrapped base type is `String` or `FixedString`).
pub fn unescape_tsv_bytes(raw: &[u8], unescape_single_quote: bool) -> Vec<u8> {
    if !raw.contains(&b'\\') {
        return raw.to_vec();
    }
    let mut out = Vec::with_capacity(raw.len());
    let mut i = 0usize;
    while i < raw.len() {
        let b = raw[i];
        if b == b'\\' && i + 1 < raw.len() {
            match raw[i + 1] {
                b'0' => {
                    out.push(0);
                    i += 2;
                }
                b'b' => {
                    out.push(0x08);
                    i += 2;
                }
                b't' => {
                    out.push(b'\t');
                    i += 2;
                }
                b'n' => {
                    out.push(b'\n');
                    i += 2;
                }
                b'f' => {
                    out.push(0x0c);
                    i += 2;
                }
                b'r' => {
                    out.push(b'\r');
                    i += 2;
                }
                b'\\' => {
                    out.push(b'\\');
                    i += 2;
                }
                b'\'' if unescape_single_quote => {
                    out.push(b'\'');
                    i += 2;
                }
                _ => {
                    // Unknown escape (or `\'` in composite column): preserve verbatim.
                    out.push(b);
                    i += 1;
                }
            }
        } else {
            out.push(b);
            i += 1;
        }
    }
    out
}

/// Parses a TSV header line (column names or SQL types), unescaping single quotes.
pub fn parse_header_line(line: &[u8]) -> Vec<String> {
    line.split(|&b| b == b'\t')
        .map(|cell| {
            let unescaped = unescape_tsv_bytes(cell, true);
            String::from_utf8_lossy(&unescaped).into_owned()
        })
        .collect()
}

/// Parses a TSV data row into lossless `Option<Vec<u8>>` cells (`None` = SQL `NULL` `\N`).
///
/// Rejects truncated or mismatched column counts with [`Error::Protocol`].
pub fn parse_data_line(line: &[u8], columns: &[ColumnType]) -> Result<Vec<Option<Vec<u8>>>> {
    let mut out = Vec::with_capacity(columns.len());
    let mut col_idx = 0usize;
    for raw_cell in line.split(|&b| b == b'\t') {
        if col_idx >= columns.len() {
            return Err(Error::Protocol(format!(
                "TSV row has more columns than header ({})",
                columns.len()
            )));
        }
        if raw_cell == b"\\N" {
            out.push(None);
        } else {
            let unescape_quote = columns[col_idx].is_string_tsv();
            out.push(Some(unescape_tsv_bytes(raw_cell, unescape_quote)));
        }
        col_idx += 1;
    }
    if col_idx != columns.len() {
        return Err(Error::Protocol(format!(
            "truncated TSV row: expected {} columns, got {col_idx}",
            columns.len()
        )));
    }
    Ok(out)
}

/// Decodes a single unescaped TSV cell byte slice into a typed [`Value`] using its [`ColumnType`].
pub fn decode_cell(raw: Option<&[u8]>, col: &ColumnType, raw_strings: bool) -> Result<Value> {
    let Some(bytes) = raw else {
        return Ok(Value::Null);
    };
    if col.is_string_tsv() {
        if raw_strings {
            return Ok(Value::Bytes(bytes.to_vec()));
        }
        return match String::from_utf8(bytes.to_vec()) {
            Ok(s) => Ok(Value::String(s)),
            Err(e) => Ok(Value::Bytes(e.into_bytes())),
        };
    }

    // Composites need raw byte-level parsing when `raw_strings` is true so non-UTF-8 inner strings stay lossless.
    match col.base_type.as_str() {
        "Array" | "QBit" => {
            let elem_ty = col
                .element_type
                .as_deref()
                .cloned()
                .unwrap_or_else(|| ColumnType::parse("", "String"));
            return parse_composite_array(bytes, &elem_ty, raw_strings);
        }
        "Map" => {
            let k_ty = col
                .key_type
                .as_deref()
                .cloned()
                .unwrap_or_else(|| ColumnType::parse("", "String"));
            let v_ty = col
                .value_type
                .as_deref()
                .cloned()
                .unwrap_or_else(|| ColumnType::parse("", "String"));
            return parse_composite_map(bytes, &k_ty, &v_ty, raw_strings);
        }
        "Tuple" | "Nested" => {
            return parse_composite_tuple(bytes, col, raw_strings);
        }
        _ => {}
    }

    let text = std::str::from_utf8(bytes).map_err(|e| {
        Error::Decode(format!(
            "invalid UTF-8 in {} column {:?}: {e}",
            col.base_type, col.name
        ))
    })?;
    let trimmed = text.trim();

    match col.base_type.as_str() {
        "Bool" => match trimmed.to_ascii_lowercase().as_str() {
            "true" | "1" => Ok(Value::Bool(true)),
            "false" | "0" => Ok(Value::Bool(false)),
            _ => Err(Error::Decode(format!("invalid Bool {trimmed:?}"))),
        },
        "Int8" | "Int16" | "Int32" | "Int64" => trimmed
            .parse::<i64>()
            .map(Value::Int)
            .map_err(|e| Error::Decode(format!("invalid {} {trimmed:?}: {e}", col.base_type))),
        "UInt8" | "UInt16" | "UInt32" | "UInt64" => trimmed
            .parse::<u64>()
            .map(Value::Uint)
            .map_err(|e| Error::Decode(format!("invalid {} {trimmed:?}: {e}", col.base_type))),
        "Int128" => trimmed
            .parse::<i128>()
            .map(Value::Int128)
            .map_err(|e| Error::Decode(format!("invalid Int128 {trimmed:?}: {e}"))),
        "UInt128" => trimmed
            .parse::<u128>()
            .map(Value::Uint128)
            .map_err(|e| Error::Decode(format!("invalid UInt128 {trimmed:?}: {e}"))),
        "Int256" | "UInt256" => Ok(Value::BigInt(trimmed.to_string())),
        "Float16" | "BFloat16" | "Float32" => parse_f32(trimmed).map(Value::Float32),
        "Float64" => parse_f64(trimmed).map(Value::Float64),
        "Decimal" => Decimal::parse(trimmed).map(Value::Decimal),
        "Date" | "Date32" => CoordinatorDate::parse(trimmed).map(Value::Date),
        "Time" | "Time64" => CoordinatorTime::parse(trimmed).map(Value::Time),
        "DateTime" | "DateTime64" => CoordinatorDateTime::parse(trimmed).map(Value::DateTime),
        "UUID" => Uuid::parse(trimmed).map(Value::Uuid),
        "JSON" => Ok(Value::Json(text.to_string())),
        _ => Ok(Value::String(text.to_string())),
    }
}

fn parse_f32(s: &str) -> Result<f32> {
    match s.to_ascii_lowercase().as_str() {
        "nan" | "+nan" | "-nan" => Ok(f32::NAN),
        "inf" | "+inf" | "infinity" | "+infinity" => Ok(f32::INFINITY),
        "-inf" | "-infinity" => Ok(f32::NEG_INFINITY),
        _ => s
            .parse::<f32>()
            .map_err(|e| Error::Decode(format!("invalid Float32 {s:?}: {e}"))),
    }
}

fn parse_f64(s: &str) -> Result<f64> {
    match s.to_ascii_lowercase().as_str() {
        "nan" | "+nan" | "-nan" => Ok(f64::NAN),
        "inf" | "+inf" | "infinity" | "+infinity" => Ok(f64::INFINITY),
        "-inf" | "-infinity" => Ok(f64::NEG_INFINITY),
        _ => s
            .parse::<f64>()
            .map_err(|e| Error::Decode(format!("invalid Float64 {s:?}: {e}"))),
    }
}

/// Encodes a [`Value`] as a single cell for `INSERT ... FORMAT tsv`.
pub fn encode_tsv_cell(value: &Value) -> Result<Vec<u8>> {
    match value {
        Value::Null => Ok(b"\\N".to_vec()),
        Value::String(s) => Ok(escape_tsv_bytes(s.as_bytes())),
        Value::Bytes(b) => Ok(escape_tsv_bytes(b)),
        Value::Array(_) | Value::Map(_) | Value::Tuple(_) => {
            let mut raw = Vec::new();
            encode_tsv_composite_value(value, &mut raw)?;
            Ok(escape_tsv_bytes(&raw))
        }
        other => {
            let text = format_http_param(other)?;
            Ok(escape_tsv_bytes(text.as_bytes()))
        }
    }
}

fn encode_tsv_composite_value(value: &Value, out: &mut Vec<u8>) -> Result<()> {
    match value {
        Value::Array(items) => {
            out.push(b'[');
            for (idx, item) in items.iter().enumerate() {
                if idx > 0 {
                    out.push(b',');
                }
                encode_tsv_composite_item(item, out)?;
            }
            out.push(b']');
            Ok(())
        }
        Value::Map(entries) => {
            out.push(b'{');
            for (idx, (k, v)) in entries.iter().enumerate() {
                if idx > 0 {
                    out.push(b',');
                }
                encode_tsv_composite_item(k, out)?;
                out.push(b':');
                encode_tsv_composite_item(v, out)?;
            }
            out.push(b'}');
            Ok(())
        }
        Value::Tuple(items) => {
            out.push(b'(');
            for (idx, item) in items.iter().enumerate() {
                if idx > 0 {
                    out.push(b',');
                }
                encode_tsv_composite_item(item, out)?;
            }
            out.push(b')');
            Ok(())
        }
        _ => encode_tsv_composite_item(value, out),
    }
}

fn encode_tsv_composite_item(value: &Value, out: &mut Vec<u8>) -> Result<()> {
    match value {
        Value::Null => {
            out.extend_from_slice(b"NULL");
            Ok(())
        }
        Value::String(s) | Value::Json(s) => {
            push_single_quoted_bytes(s.as_bytes(), out);
            Ok(())
        }
        Value::Bytes(b) => {
            push_single_quoted_bytes(b, out);
            Ok(())
        }
        Value::Date(d) => {
            push_single_quoted_bytes(d.to_string().as_bytes(), out);
            Ok(())
        }
        Value::Time(t) => {
            push_single_quoted_bytes(t.as_str().as_bytes(), out);
            Ok(())
        }
        Value::DateTime(dt) => {
            push_single_quoted_bytes(dt.as_str().as_bytes(), out);
            Ok(())
        }
        Value::Uuid(u) => {
            push_single_quoted_bytes(u.to_string().as_bytes(), out);
            Ok(())
        }
        Value::Array(_) | Value::Map(_) | Value::Tuple(_) => encode_tsv_composite_value(value, out),
        other => {
            let text = format_http_param(other)?;
            out.extend_from_slice(text.as_bytes());
            Ok(())
        }
    }
}

fn push_single_quoted_bytes(bytes: &[u8], out: &mut Vec<u8>) {
    out.push(b'\'');
    for &b in bytes {
        match b {
            0 => out.extend_from_slice(b"\\0"),
            0x08 => out.extend_from_slice(b"\\b"),
            0x0c => out.extend_from_slice(b"\\f"),
            b'\n' => out.extend_from_slice(b"\\n"),
            b'\r' => out.extend_from_slice(b"\\r"),
            b'\t' => out.extend_from_slice(b"\\t"),
            b'\\' => out.extend_from_slice(b"\\\\"),
            b'\'' => out.extend_from_slice(b"\\'"),
            other => out.push(other),
        }
    }
    out.push(b'\'');
}

fn escape_tsv_bytes(bytes: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(bytes.len());
    for &b in bytes {
        match b {
            0 => out.extend_from_slice(b"\\0"),
            0x08 => out.extend_from_slice(b"\\b"),
            b'\t' => out.extend_from_slice(b"\\t"),
            b'\n' => out.extend_from_slice(b"\\n"),
            0x0c => out.extend_from_slice(b"\\f"),
            b'\r' => out.extend_from_slice(b"\\r"),
            b'\\' => out.extend_from_slice(b"\\\\"),
            other => out.push(other),
        }
    }
    out
}

// --- Byte-level composite parser for Array(...), Map(...), Tuple(...), Nested(...), QBit(...) ---

struct CompositeParser<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> CompositeParser<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, pos: 0 }
    }

    fn skip_ws(&mut self) {
        while self.pos < self.bytes.len() && self.bytes[self.pos].is_ascii_whitespace() {
            self.pos += 1;
        }
    }

    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    fn expect(&mut self, b: u8) -> Result<()> {
        self.skip_ws();
        if self.peek() == Some(b) {
            self.pos += 1;
            Ok(())
        } else {
            Err(Error::Decode(format!(
                "expected {:?} in composite value at offset {}",
                b as char, self.pos
            )))
        }
    }

    fn parse_item(&mut self, col: &ColumnType, raw_strings: bool) -> Result<Value> {
        self.skip_ws();
        if self.peek().is_none() {
            return Err(Error::Decode("unexpected end of composite value".into()));
        }
        // Check NULL keyword (unquoted)
        if self.bytes[self.pos..].starts_with(b"NULL") {
            let after = self.bytes.get(self.pos + 4).copied();
            if matches!(
                after,
                None | Some(b',') | Some(b']') | Some(b')') | Some(b'}') | Some(b':') | Some(b' ')
            ) {
                self.pos += 4;
                return Ok(Value::Null);
            }
        }
        match self.peek().unwrap() {
            b'\'' => {
                let raw = self.parse_single_quoted_bytes()?;
                decode_cell(Some(&raw), col, raw_strings)
            }
            b'[' => {
                let raw = self.slice_balanced(b'[', b']')?;
                decode_cell(Some(raw), col, raw_strings)
            }
            b'{' => {
                let raw = self.slice_balanced(b'{', b'}')?;
                decode_cell(Some(raw), col, raw_strings)
            }
            b'(' => {
                let raw = self.slice_balanced(b'(', b')')?;
                decode_cell(Some(raw), col, raw_strings)
            }
            _ => {
                let start = self.pos;
                while self.pos < self.bytes.len()
                    && !matches!(self.bytes[self.pos], b',' | b']' | b')' | b'}' | b':')
                {
                    self.pos += 1;
                }
                let raw = trim_ascii_bytes(&self.bytes[start..self.pos]);
                decode_cell(Some(raw), col, raw_strings)
            }
        }
    }

    fn parse_single_quoted_bytes(&mut self) -> Result<Vec<u8>> {
        self.expect(b'\'')?;
        let mut out = Vec::new();
        while self.pos < self.bytes.len() {
            let b = self.bytes[self.pos];
            if b == b'\\' && self.pos + 1 < self.bytes.len() {
                match self.bytes[self.pos + 1] {
                    b'0' => out.push(0),
                    b'b' => out.push(0x08),
                    b't' => out.push(b'\t'),
                    b'n' => out.push(b'\n'),
                    b'f' => out.push(0x0c),
                    b'r' => out.push(b'\r'),
                    b'\\' => out.push(b'\\'),
                    b'\'' => out.push(b'\''),
                    other => out.push(other),
                }
                self.pos += 2;
                continue;
            }
            if b == b'\'' {
                if self.pos + 1 < self.bytes.len() && self.bytes[self.pos + 1] == b'\'' {
                    out.push(b'\'');
                    self.pos += 2;
                    continue;
                }
                self.pos += 1;
                return Ok(out);
            }
            out.push(b);
            self.pos += 1;
        }
        Err(Error::Decode(
            "unterminated single-quoted string in composite".into(),
        ))
    }

    fn slice_balanced(&mut self, open: u8, close: u8) -> Result<&'a [u8]> {
        let start = self.pos;
        let mut depth = 0usize;
        while self.pos < self.bytes.len() {
            let b = self.bytes[self.pos];
            if b == b'\'' {
                let _ = self.parse_single_quoted_bytes()?;
                continue;
            }
            if b == open {
                depth += 1;
            } else if b == close {
                depth -= 1;
                if depth == 0 {
                    self.pos += 1;
                    return Ok(&self.bytes[start..self.pos]);
                }
            }
            self.pos += 1;
        }
        Err(Error::Decode(
            "unbalanced brackets in composite value".into(),
        ))
    }
}

fn trim_ascii_bytes(mut s: &[u8]) -> &[u8] {
    while let Some((&first, rest)) = s.split_first() {
        if first.is_ascii_whitespace() {
            s = rest;
        } else {
            break;
        }
    }
    while let Some((&last, rest)) = s.split_last() {
        if last.is_ascii_whitespace() {
            s = rest;
        } else {
            break;
        }
    }
    s
}

fn parse_composite_array(bytes: &[u8], elem_ty: &ColumnType, raw_strings: bool) -> Result<Value> {
    let mut p = CompositeParser::new(trim_ascii_bytes(bytes));
    p.expect(b'[')?;
    p.skip_ws();
    let mut items = Vec::new();
    if p.peek() == Some(b']') {
        return Ok(Value::Array(items));
    }
    loop {
        items.push(p.parse_item(elem_ty, raw_strings)?);
        p.skip_ws();
        match p.peek() {
            Some(b',') => p.pos += 1,
            Some(b']') => break,
            _ => return Err(Error::Decode("expected ',' or ']' in Array".into())),
        }
    }
    Ok(Value::Array(items))
}

fn parse_composite_map(
    bytes: &[u8],
    key_ty: &ColumnType,
    val_ty: &ColumnType,
    raw_strings: bool,
) -> Result<Value> {
    let mut p = CompositeParser::new(trim_ascii_bytes(bytes));
    p.expect(b'{')?;
    p.skip_ws();
    let mut entries = Vec::new();
    if p.peek() == Some(b'}') {
        return Ok(Value::Map(entries));
    }
    loop {
        let k = p.parse_item(key_ty, raw_strings)?;
        p.expect(b':')?;
        let v = p.parse_item(val_ty, raw_strings)?;
        entries.push((k, v));
        p.skip_ws();
        match p.peek() {
            Some(b',') => p.pos += 1,
            Some(b'}') => break,
            _ => return Err(Error::Decode("expected ',' or '}' in Map".into())),
        }
    }
    Ok(Value::Map(entries))
}

fn parse_composite_tuple(bytes: &[u8], col: &ColumnType, raw_strings: bool) -> Result<Value> {
    let trimmed = trim_ascii_bytes(bytes);
    // Nested(...) serializes as an Array of Tuples `[...]` in CoordinatorDB.
    if trimmed.starts_with(b"[") {
        let tuple_col = ColumnType {
            base_type: "Tuple".to_string(),
            ..col.clone()
        };
        return parse_composite_array(trimmed, &tuple_col, raw_strings);
    }
    let mut p = CompositeParser::new(trimmed);
    p.expect(b'(')?;
    p.skip_ws();
    let mut items = Vec::new();
    if p.peek() == Some(b')') {
        return Ok(Value::Tuple(items));
    }
    let default_str = ColumnType::parse("", "String");
    let mut idx = 0usize;
    loop {
        let field_ty = col
            .fields
            .get(idx)
            .map(|f| &f.field_type)
            .unwrap_or(&default_str);
        items.push(p.parse_item(field_ty, raw_strings)?);
        idx += 1;
        p.skip_ws();
        match p.peek() {
            Some(b',') => {
                p.pos += 1;
                p.skip_ws();
                if p.peek() == Some(b')') {
                    break;
                }
            }
            Some(b')') => break,
            _ => return Err(Error::Decode("expected ',' or ')' in Tuple".into())),
        }
    }
    Ok(Value::Tuple(items))
}
