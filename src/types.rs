//! CoordinatorDB SQL column type metadata and exact value/domain types
//! (`ColumnType`, `Decimal`, `CoordinatorDate`, `CoordinatorTime`, `CoordinatorDateTime`, `Uuid`, `Value`).

use std::fmt;
use std::str::FromStr;

use crate::error::{Error, Result};

/// A single element inside a `Tuple(...)` or `Nested(...)` column type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TupleField {
    /// Field name (empty for positional/unnamed tuple elements).
    pub name: String,
    /// Parsed field type.
    pub field_type: ColumnType,
}

/// Parsed CoordinatorDB SQL column type metadata (from line 2 of `tsv_with_column_names_and_types`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnType {
    /// Column name (from line 1 of the TSV header, or empty if parsed standalone).
    pub name: String,
    /// Full raw SQL type string as returned by CoordinatorDB.
    pub raw_type: String,
    /// Canonical unwrapped base type name (`Int64`, `Decimal`, `String`, `Array`, `Tuple`, `QBit`, etc.).
    pub base_type: String,
    /// Whether the column is wrapped in `Nullable(...)`.
    pub nullable: bool,
    /// Whether the column is wrapped in `LowCardinality(...)`.
    pub low_cardinality: bool,
    /// Precision (or byte length for `FixedString(N)`, or display precision for `DateTime64`/`UInt64`).
    pub precision: u32,
    /// Scale (fractional digits for `Decimal(P, S)`, `DateTime64(S, ...)`, `Time64(S)`).
    pub scale: u32,
    /// Timezone name for `DateTime('TZ')` / `DateTime64(S, 'TZ')` (empty if unspecified -> UTC).
    pub timezone: String,
    /// Fixed byte length for `FixedString(N)`.
    pub fixed_len: Option<usize>,
    /// Element type for `Array(T)` or `QBit(E, D)`.
    pub element_type: Option<Box<ColumnType>>,
    /// Key type for `Map(K, V)`.
    pub key_type: Option<Box<ColumnType>>,
    /// Value type for `Map(K, V)`.
    pub value_type: Option<Box<ColumnType>>,
    /// Named/positional fields for `Tuple(...)` or `Nested(...)`.
    pub fields: Vec<TupleField>,
    /// Dimensions `D` for `QBit(E, D)`.
    pub dimensions: Option<u32>,
}

impl ColumnType {
    /// Parses a raw CoordinatorDB SQL type string with an associated column name.
    pub fn parse(name: impl Into<String>, raw_type: impl Into<String>) -> Self {
        let name = name.into();
        let raw_type = raw_type.into();
        let mut inner = raw_type.trim();
        let mut nullable = false;
        let mut low_cardinality = false;

        loop {
            if let Some(arg) = strip_wrapper(inner, "Nullable") {
                nullable = true;
                inner = arg.trim();
                continue;
            }
            if let Some(arg) = strip_wrapper(inner, "LowCardinality") {
                low_cardinality = true;
                inner = arg.trim();
                continue;
            }
            if let Some(arg) = strip_wrapper(inner, "SimpleAggregateFunction") {
                // SimpleAggregateFunction(fn, T) or SimpleAggregateFunction(ver, fn, T)
                let parts = split_top_level_commas(arg);
                if let Some(last) = parts.last() {
                    inner = last.trim();
                    continue;
                }
            }
            break;
        }

        let (head, args_opt) = split_type_head_and_args(inner);
        let base_type = canonical_base_type(head);
        let mut precision = 0u32;
        let mut scale = 0u32;
        let mut timezone = String::new();
        let mut fixed_len = None;
        let mut element_type = None;
        let mut key_type = None;
        let mut value_type = None;
        let mut fields = Vec::new();
        let mut dimensions = None;

        match base_type.as_str() {
            "UInt8" => precision = 3,
            "UInt16" => precision = 5,
            "UInt32" => precision = 10,
            "UInt64" => precision = 20,
            "UInt128" => precision = 39,
            "UInt256" => precision = 78,
            "Int8" => precision = 3,
            "Int16" => precision = 5,
            "Int32" => precision = 10,
            "Int64" => precision = 19,
            "Int128" => precision = 39,
            "Int256" => precision = 77,
            "FixedString" => {
                if let Some(args) = args_opt {
                    if let Ok(n) = args.trim().parse::<u32>() {
                        precision = n;
                        fixed_len = Some(n as usize);
                    }
                }
            }
            "Decimal" => {
                if let Some(args) = args_opt {
                    let parts = split_top_level_commas(args);
                    if let Some(p) = parts.first().and_then(|s| s.trim().parse::<u32>().ok()) {
                        precision = p;
                    }
                    if let Some(s) = parts.get(1).and_then(|s| s.trim().parse::<u32>().ok()) {
                        scale = s;
                    }
                }
            }
            "Decimal32" => {
                precision = 9;
                if let Some(args) = args_opt {
                    scale = args.trim().parse::<u32>().unwrap_or(0);
                }
            }
            "Decimal64" => {
                precision = 18;
                if let Some(args) = args_opt {
                    scale = args.trim().parse::<u32>().unwrap_or(0);
                }
            }
            "Decimal128" => {
                precision = 38;
                if let Some(args) = args_opt {
                    scale = args.trim().parse::<u32>().unwrap_or(0);
                }
            }
            "Decimal256" => {
                precision = 76;
                if let Some(args) = args_opt {
                    scale = args.trim().parse::<u32>().unwrap_or(0);
                }
            }
            "DateTime" => {
                precision = 19;
                if let Some(args) = args_opt {
                    timezone = unquote_type_string(args.trim());
                }
            }
            "DateTime64" => {
                if let Some(args) = args_opt {
                    let parts = split_top_level_commas(args);
                    if let Some(s) = parts.first().and_then(|v| v.trim().parse::<u32>().ok()) {
                        scale = s;
                    }
                    if let Some(tz) = parts.get(1) {
                        timezone = unquote_type_string(tz.trim());
                    }
                }
                precision = if scale > 0 { 20 + scale } else { 19 };
            }
            "Time64" => {
                if let Some(args) = args_opt {
                    scale = args.trim().parse::<u32>().unwrap_or(0);
                }
                precision = if scale > 0 { 9 + scale } else { 8 };
            }
            "Array" => {
                if let Some(args) = args_opt {
                    element_type = Some(Box::new(Self::parse("", args.trim())));
                }
            }
            "Map" => {
                if let Some(args) = args_opt {
                    let parts = split_top_level_commas(args);
                    if let Some(k) = parts.first() {
                        key_type = Some(Box::new(Self::parse("", k.trim())));
                    }
                    if let Some(v) = parts.get(1) {
                        value_type = Some(Box::new(Self::parse("", v.trim())));
                    }
                }
            }
            "Tuple" | "Nested" => {
                if let Some(args) = args_opt {
                    for part in split_top_level_commas(args) {
                        let p = part.trim();
                        if p.is_empty() {
                            continue;
                        }
                        let (fname, ftype) = split_tuple_field(p);
                        fields.push(TupleField {
                            name: fname.clone(),
                            field_type: Self::parse(fname, ftype),
                        });
                    }
                }
            }
            "QBit" => {
                if let Some(args) = args_opt {
                    let parts = split_top_level_commas(args);
                    if let Some(e) = parts.first() {
                        element_type = Some(Box::new(Self::parse("", e.trim())));
                    }
                    if let Some(d) = parts.get(1).and_then(|v| v.trim().parse::<u32>().ok()) {
                        dimensions = Some(d);
                    }
                }
            }
            _ => {}
        }

        // Normalize Decimal32/64/128/256 base_type to Decimal for contract consistency if needed,
        // keeping canonical Decimal when explicitly Decimal(...).
        let normalized_base = match base_type.as_str() {
            "Decimal32" | "Decimal64" | "Decimal128" | "Decimal256" => "Decimal".to_string(),
            _ => base_type,
        };

        Self {
            name,
            raw_type,
            base_type: normalized_base,
            nullable,
            low_cardinality,
            precision,
            scale,
            timezone,
            fixed_len,
            element_type,
            key_type,
            value_type,
            fields,
            dimensions,
        }
    }

    /// Returns `true` when CoordinatorDB's `tsv.rs` escapes `'` as `\'` in this column's cells
    /// (unwrapped base type is `String` or `FixedString`).
    pub fn is_string_tsv(&self) -> bool {
        matches!(self.base_type.as_str(), "String" | "FixedString")
    }
}

fn strip_wrapper<'a>(s: &'a str, wrapper: &str) -> Option<&'a str> {
    let sb = s.as_bytes();
    let wb = wrapper.as_bytes();
    if sb.len() <= wb.len() + 2 {
        return None;
    }
    if !sb[..wb.len()].eq_ignore_ascii_case(wb) {
        return None;
    }
    let rest = s[wb.len()..].trim_start();
    if rest.starts_with('(') && rest.ends_with(')') {
        // Verify the opening '(' matches the final ')'.
        let bytes = rest.as_bytes();
        let mut depth = 0i32;
        let mut i = 0usize;
        while i < bytes.len() {
            match bytes[i] {
                b'\'' | b'"' | b'`' => {
                    i = skip_type_quoted(bytes, i);
                    continue;
                }
                b'(' => depth += 1,
                b')' => {
                    depth -= 1;
                    if depth == 0 {
                        return if i == bytes.len() - 1 {
                            Some(&rest[1..rest.len() - 1])
                        } else {
                            None
                        };
                    }
                }
                _ => {}
            }
            i += 1;
        }
    }
    None
}

fn split_type_head_and_args(s: &str) -> (&str, Option<&str>) {
    let bytes = s.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'\'' | b'"' | b'`' => i = skip_type_quoted(bytes, i),
            b'(' => {
                if s.ends_with(')') {
                    return (s[..i].trim(), Some(&s[i + 1..s.len() - 1]));
                }
                return (s.trim(), None);
            }
            _ => i += 1,
        }
    }
    (s.trim(), None)
}

fn canonical_base_type(head: &str) -> String {
    match head.trim() {
        s if s.eq_ignore_ascii_case("String") || s.eq_ignore_ascii_case("Text") => "String".into(),
        s if s.eq_ignore_ascii_case("FixedString") => "FixedString".into(),
        s if s.eq_ignore_ascii_case("Bool") || s.eq_ignore_ascii_case("Boolean") => "Bool".into(),
        s if s.eq_ignore_ascii_case("Int8") => "Int8".into(),
        s if s.eq_ignore_ascii_case("Int16") => "Int16".into(),
        s if s.eq_ignore_ascii_case("Int32") => "Int32".into(),
        s if s.eq_ignore_ascii_case("Int64") => "Int64".into(),
        s if s.eq_ignore_ascii_case("Int128") => "Int128".into(),
        s if s.eq_ignore_ascii_case("Int256") => "Int256".into(),
        s if s.eq_ignore_ascii_case("UInt8") => "UInt8".into(),
        s if s.eq_ignore_ascii_case("UInt16") => "UInt16".into(),
        s if s.eq_ignore_ascii_case("UInt32") => "UInt32".into(),
        s if s.eq_ignore_ascii_case("UInt64") => "UInt64".into(),
        s if s.eq_ignore_ascii_case("UInt128") => "UInt128".into(),
        s if s.eq_ignore_ascii_case("UInt256") => "UInt256".into(),
        s if s.eq_ignore_ascii_case("Float16") => "Float16".into(),
        s if s.eq_ignore_ascii_case("BFloat16") => "BFloat16".into(),
        s if s.eq_ignore_ascii_case("Float32") => "Float32".into(),
        s if s.eq_ignore_ascii_case("Float64") => "Float64".into(),
        s if s.eq_ignore_ascii_case("Decimal") => "Decimal".into(),
        s if s.eq_ignore_ascii_case("Decimal32") => "Decimal32".into(),
        s if s.eq_ignore_ascii_case("Decimal64") => "Decimal64".into(),
        s if s.eq_ignore_ascii_case("Decimal128") => "Decimal128".into(),
        s if s.eq_ignore_ascii_case("Decimal256") => "Decimal256".into(),
        s if s.eq_ignore_ascii_case("Date") => "Date".into(),
        s if s.eq_ignore_ascii_case("Date32") => "Date32".into(),
        s if s.eq_ignore_ascii_case("Time") => "Time".into(),
        s if s.eq_ignore_ascii_case("Time64") => "Time64".into(),
        s if s.eq_ignore_ascii_case("DateTime") => "DateTime".into(),
        s if s.eq_ignore_ascii_case("DateTime64") => "DateTime64".into(),
        s if s.eq_ignore_ascii_case("UUID") => "UUID".into(),
        s if s.eq_ignore_ascii_case("IPv4") => "IPv4".into(),
        s if s.eq_ignore_ascii_case("IPv6") => "IPv6".into(),
        s if s.eq_ignore_ascii_case("Array") => "Array".into(),
        s if s.eq_ignore_ascii_case("Map") => "Map".into(),
        s if s.eq_ignore_ascii_case("Tuple") => "Tuple".into(),
        s if s.eq_ignore_ascii_case("Nested") => "Nested".into(),
        s if s.eq_ignore_ascii_case("QBit") => "QBit".into(),
        s if s.eq_ignore_ascii_case("JSON") => "JSON".into(),
        s if s.eq_ignore_ascii_case("Bitmap") => "Bitmap".into(),
        other => other.to_string(),
    }
}

fn split_top_level_commas(s: &str) -> Vec<&str> {
    let bytes = s.as_bytes();
    let mut parts = Vec::new();
    let mut depth = 0i32;
    let mut start = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        match bytes[i] {
            b'\'' | b'"' | b'`' => {
                i = skip_type_quoted(bytes, i);
                continue;
            }
            b'(' | b'[' | b'{' => depth += 1,
            b')' | b']' | b'}' => depth -= 1,
            b',' if depth == 0 => {
                parts.push(&s[start..i]);
                start = i + 1;
            }
            _ => {}
        }
        i += 1;
    }
    if start <= s.len() {
        parts.push(&s[start..]);
    }
    parts
}

fn split_tuple_field(field: &str) -> (String, &str) {
    let trimmed = field.trim();
    let bytes = trimmed.as_bytes();
    if bytes.is_empty() {
        return (String::new(), trimmed);
    }
    // Backtick- or double-quoted field name: `a b` Int8 or "a b" Int8
    if bytes[0] == b'`' || bytes[0] == b'"' {
        let end = skip_type_quoted(bytes, 0);
        if end < bytes.len() {
            let rest = trimmed[end..].trim();
            if !rest.is_empty() {
                let raw_name = &trimmed[1..end - 1];
                return (unescape_quoted_ident(raw_name, bytes[0]), rest);
            }
        }
        return (String::new(), trimmed);
    }
    // Plain identifier followed by whitespace and a type (not inside parens): e.g. `k String`
    let mut i = 0;
    while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
        i += 1;
    }
    if i > 0 && i < bytes.len() && bytes[i].is_ascii_whitespace() {
        let rest = trimmed[i..].trim();
        if !rest.is_empty() {
            return (trimmed[..i].to_string(), rest);
        }
    }
    (String::new(), trimmed)
}

fn skip_type_quoted(bytes: &[u8], start: usize) -> usize {
    let quote = bytes[start];
    let mut i = start + 1;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'\\' && i + 1 < bytes.len() {
            i += 2;
            continue;
        }
        if b == quote {
            if i + 1 < bytes.len() && bytes[i + 1] == quote {
                i += 2;
                continue;
            }
            return i + 1;
        }
        i += 1;
    }
    bytes.len()
}

fn unescape_quoted_ident(inner: &str, quote: u8) -> String {
    let bytes = inner.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\\' && i + 1 < bytes.len() {
            match bytes[i + 1] {
                b'n' => out.push(b'\n'),
                b'r' => out.push(b'\r'),
                b't' => out.push(b'\t'),
                b'0' => out.push(0),
                other => out.push(other),
            }
            i += 2;
            continue;
        }
        if bytes[i] == quote && i + 1 < bytes.len() && bytes[i + 1] == quote {
            out.push(quote);
            i += 2;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn unquote_type_string(s: &str) -> String {
    if s.len() >= 2 && s.starts_with('\'') && s.ends_with('\'') {
        unescape_quoted_ident(&s[1..s.len() - 1], b'\'')
    } else if s.len() >= 2 && s.starts_with('"') && s.ends_with('"') {
        unescape_quoted_ident(&s[1..s.len() - 1], b'"')
    } else {
        s.to_string()
    }
}

/// Exact fixed-point decimal string (never rounded through IEEE-754 `f64`).
///
/// Rejects scientific notation (`1e-20`), fractions (`1/3`), NaN/Inf, and non-numeric strings.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Decimal(String);

impl Decimal {
    /// Parses and validates a strict base-10 fixed-point decimal string (`[+-]?\d+(\.\d+)?`).
    pub fn parse(raw: &str) -> Result<Self> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err(Error::Decode("empty decimal".into()));
        }
        let unsigned = if let Some(rest) = trimmed.strip_prefix('-') {
            rest
        } else if let Some(rest) = trimmed.strip_prefix('+') {
            rest
        } else {
            trimmed
        };
        if unsigned.is_empty() {
            return Err(Error::Decode(format!("invalid decimal {raw:?}")));
        }
        let mut dot_count = 0usize;
        let mut digit_count = 0usize;
        for b in unsigned.bytes() {
            if b.is_ascii_digit() {
                digit_count += 1;
            } else if b == b'.' {
                dot_count += 1;
                if dot_count > 1 {
                    return Err(Error::Decode(format!("invalid decimal {raw:?}")));
                }
            } else {
                return Err(Error::Decode(format!(
                    "invalid fixed-point decimal {raw:?} (scientific notation and fractions are rejected)"
                )));
            }
        }
        if digit_count == 0 {
            return Err(Error::Decode(format!("invalid decimal {raw:?}")));
        }
        // Reject bare leading or trailing dot like ".5" -> normalize or reject? Allow only digits around dot.
        if unsigned.starts_with('.') || unsigned.ends_with('.') {
            return Err(Error::Decode(format!("invalid decimal {raw:?}")));
        }
        let normalized = trimmed.strip_prefix('+').unwrap_or(trimmed).to_string();
        Ok(Self(normalized))
    }

    /// Returns the exact fixed-point decimal string representation.
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Returns `(precision, scale)` needed to represent this value in `Decimal(P, S)`.
    pub fn precision_and_scale(&self) -> (u32, u32) {
        let unsigned = self.0.strip_prefix('-').unwrap_or(&self.0);
        let (int_part, frac_part) = match unsigned.split_once('.') {
            Some((i, f)) => (i, f),
            None => (unsigned, ""),
        };
        let int_trimmed = int_part.trim_start_matches('0');
        let int_digits = int_trimmed
            .len()
            .max(if frac_part.is_empty() { 1 } else { 0 });
        let scale = frac_part.len() as u32;
        let precision = (int_digits as u32 + scale).max(1);
        (precision, scale)
    }

    /// Counts total decimal digits (excluding sign and decimal point).
    pub fn digit_count(&self) -> usize {
        self.0.bytes().filter(u8::is_ascii_digit).count()
    }
}

impl fmt::Display for Decimal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl FromStr for Decimal {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self> {
        Self::parse(s)
    }
}

/// ISO-8601 calendar date (`YYYY-MM-DD`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct CoordinatorDate {
    /// Calendar year (e.g. `2026`).
    pub year: i32,
    /// Month (`1..=12`).
    pub month: u8,
    /// Day of month (`1..=31`).
    pub day: u8,
}

impl CoordinatorDate {
    /// Creates a validated calendar date.
    pub fn new(year: i32, month: u8, day: u8) -> Result<Self> {
        if !(1..=12).contains(&month) || !(1..=31).contains(&day) {
            return Err(Error::Decode(format!(
                "invalid date {year:04}-{month:02}-{day:02}"
            )));
        }
        Ok(Self { year, month, day })
    }

    /// Parses `YYYY-MM-DD` (including negative years like `-0001-01-01`).
    pub fn parse(raw: &str) -> Result<Self> {
        let s = raw.trim();
        let (neg, rest) = match s.strip_prefix('-') {
            Some(r) => (true, r),
            None => (false, s),
        };
        let mut parts = rest.split('-');
        let abs_y: i32 = parts
            .next()
            .and_then(|v| v.parse().ok())
            .ok_or_else(|| Error::Decode(format!("invalid date {raw:?}")))?;
        let y = if neg { -abs_y } else { abs_y };
        let m: u8 = parts
            .next()
            .and_then(|v| v.parse().ok())
            .ok_or_else(|| Error::Decode(format!("invalid date {raw:?}")))?;
        let d: u8 = parts
            .next()
            .and_then(|v| v.parse().ok())
            .ok_or_else(|| Error::Decode(format!("invalid date {raw:?}")))?;
        if parts.next().is_some() {
            return Err(Error::Decode(format!("invalid date {raw:?}")));
        }
        Self::new(y, m, d)
    }
}

impl fmt::Display for CoordinatorDate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.year < 0 {
            write!(
                f,
                "-{:04}-{:02}-{:02}",
                self.year.unsigned_abs(),
                self.month,
                self.day
            )
        } else {
            write!(f, "{:04}-{:02}-{:02}", self.year, self.month, self.day)
        }
    }
}

impl FromStr for CoordinatorDate {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self> {
        Self::parse(s)
    }
}

/// Signed wall/interval time matching CoordinatorDB `Time`/`Time64` (`-999:59:59`..`+999:59:59`).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct CoordinatorTime {
    /// Canonical string representation (e.g. `"12:34:56"`, `"-12:30:00.123456"`, `"100:00:00"`).
    text: String,
    /// Number of fractional digits (0 for `Time`, 1..=9 for `Time64`).
    scale: u8,
}

impl CoordinatorTime {
    /// Parses a CoordinatorDB `Time` / `Time64` string (`[+-]?HHH:MM:SS[.fffffffff]`).
    pub fn parse(raw: &str) -> Result<Self> {
        let s = raw.trim();
        if s.is_empty() {
            return Err(Error::Decode("empty time".into()));
        }
        let (sign, rest) = if let Some(r) = s.strip_prefix('-') {
            ("-", r)
        } else if let Some(r) = s.strip_prefix('+') {
            ("", r)
        } else {
            ("", s)
        };
        let (hms, frac) = match rest.split_once('.') {
            Some((a, b)) => (a, Some(b)),
            None => (rest, None),
        };
        let parts: Vec<&str> = hms.split(':').collect();
        if parts.len() != 3 {
            return Err(Error::Decode(format!("invalid time {raw:?}")));
        }
        let h: u32 = parts[0]
            .parse()
            .map_err(|_| Error::Decode(format!("invalid time hours in {raw:?}")))?;
        let m: u32 = parts[1]
            .parse()
            .map_err(|_| Error::Decode(format!("invalid time minutes in {raw:?}")))?;
        let sec: u32 = parts[2]
            .parse()
            .map_err(|_| Error::Decode(format!("invalid time seconds in {raw:?}")))?;
        if h > 999 || m > 59 || sec > 59 {
            return Err(Error::Decode(format!("time out of range {raw:?}")));
        }
        let (scale, formatted) = match frac {
            Some(f) => {
                if f.is_empty() || f.len() > 9 || !f.bytes().all(|b| b.is_ascii_digit()) {
                    return Err(Error::Decode(format!("invalid fractional time {raw:?}")));
                }
                (f.len() as u8, format!("{sign}{h:02}:{m:02}:{sec:02}.{f}"))
            }
            None => (0, format!("{sign}{h:02}:{m:02}:{sec:02}")),
        };
        Ok(Self {
            text: formatted,
            scale,
        })
    }

    /// Returns the canonical time text.
    pub fn as_str(&self) -> &str {
        &self.text
    }

    /// Returns the fractional precision (`0` for `Time`, `1..=9` for `Time64`).
    pub fn scale(&self) -> u8 {
        self.scale
    }
}

impl fmt::Display for CoordinatorTime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.text)
    }
}

impl FromStr for CoordinatorTime {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self> {
        Self::parse(s)
    }
}

/// UTC date-time matching CoordinatorDB `DateTime('UTC')` / `DateTime64(scale, 'UTC')`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct CoordinatorDateTime {
    /// Canonical UTC text (`YYYY-MM-DD HH:MM:SS` or `YYYY-MM-DD HH:MM:SS.fffffffff`).
    text: String,
    /// Fractional digit precision (`0`, `3`, `6`, `9`, etc.).
    scale: u8,
}

impl CoordinatorDateTime {
    /// Parses `YYYY-MM-DD HH:MM:SS[.fff]` or ISO-8601 `YYYY-MM-DDTHH:MM:SS[.fff]Z`.
    pub fn parse(raw: &str) -> Result<Self> {
        let s = raw.trim().strip_suffix('Z').unwrap_or(raw.trim());
        let (date_part, time_part) = s
            .split_once(' ')
            .or_else(|| s.split_once('T'))
            .ok_or_else(|| Error::Decode(format!("invalid datetime {raw:?}")))?;
        let date = CoordinatorDate::parse(date_part)?;
        let time = CoordinatorTime::parse(time_part)?;
        let text = format!("{date} {time}");
        Ok(Self {
            text,
            scale: time.scale(),
        })
    }

    /// Returns the canonical `YYYY-MM-DD HH:MM:SS[.fff]` UTC string.
    pub fn as_str(&self) -> &str {
        &self.text
    }

    /// Returns fractional precision (`0` for `DateTime`, `1..=9` for `DateTime64`).
    pub fn scale(&self) -> u8 {
        self.scale
    }
}

impl fmt::Display for CoordinatorDateTime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.text)
    }
}

impl FromStr for CoordinatorDateTime {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self> {
        Self::parse(s)
    }
}

/// Canonical 128-bit UUID (`xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Uuid([u8; 16]);

impl Uuid {
    /// Generates a cryptographically random UUIDv4 using OS entropy (`getrandom`).
    pub fn new_v4() -> Self {
        let mut bytes = [0u8; 16];
        getrandom::getrandom(&mut bytes).expect("OS RNG unavailable for UUIDv4 generation");
        bytes[6] = (bytes[6] & 0x0f) | 0x40; // version 4
        bytes[8] = (bytes[8] & 0x3f) | 0x80; // variant RFC 4122
        Self(bytes)
    }

    /// Returns the raw 16 bytes.
    pub const fn as_bytes(&self) -> &[u8; 16] {
        &self.0
    }

    /// Parses a hyphenated or 32-hex UUID string.
    pub fn parse(raw: &str) -> Result<Self> {
        let s = raw.trim();
        let hex: String = s.chars().filter(|&c| c != '-').collect();
        if hex.len() != 32 {
            return Err(Error::Decode(format!("invalid UUID {raw:?}")));
        }
        let mut out = [0u8; 16];
        let b = hex.as_bytes();
        for i in 0..16 {
            let hi = (b[i * 2] as char)
                .to_digit(16)
                .ok_or_else(|| Error::Decode(format!("invalid UUID {raw:?}")))?;
            let lo = (b[i * 2 + 1] as char)
                .to_digit(16)
                .ok_or_else(|| Error::Decode(format!("invalid UUID {raw:?}")))?;
            out[i] = ((hi << 4) | lo) as u8;
        }
        Ok(Self(out))
    }
}

impl fmt::Display for Uuid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let b = &self.0;
        write!(
            f,
            "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
            b[0], b[1], b[2], b[3],
            b[4], b[5],
            b[6], b[7],
            b[8], b[9],
            b[10], b[11], b[12], b[13], b[14], b[15]
        )
    }
}

impl FromStr for Uuid {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self> {
        Self::parse(s)
    }
}

/// Dynamic typed CoordinatorDB value for parameter binding, batch inserts, and decoded cells.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    /// SQL `NULL`.
    Null,
    /// `Bool`.
    Bool(bool),
    /// Signed integer (`Int8`..`Int64`).
    Int(i64),
    /// Unsigned integer (`UInt8`..`UInt64`).
    Uint(u64),
    /// `Int128`.
    Int128(i128),
    /// `UInt128`.
    Uint128(u128),
    /// Arbitrary-precision base-10 integer string (`Int256` / `UInt256`).
    BigInt(String),
    /// `Float32`.
    Float32(f32),
    /// `Float64`.
    Float64(f64),
    /// Exact fixed-point `Decimal(P, S)`.
    Decimal(Decimal),
    /// UTF-8 `String` / `FixedString` / `IPv4` / `IPv6` / `Bitmap` / `Enum`.
    String(String),
    /// Arbitrary raw binary bytes (`String` / `FixedString` with `0x00` or non-UTF-8).
    Bytes(Vec<u8>),
    /// `Date` / `Date32`.
    Date(CoordinatorDate),
    /// `Time` / `Time64`.
    Time(CoordinatorTime),
    /// `DateTime` / `DateTime64`.
    DateTime(CoordinatorDateTime),
    /// `UUID`.
    Uuid(Uuid),
    /// `Array(T)` or `QBit(E, D)`.
    Array(Vec<Value>),
    /// `Map(K, V)` (order-preserving key-value pairs).
    Map(Vec<(Value, Value)>),
    /// `Tuple(...)`.
    Tuple(Vec<Value>),
    /// Raw JSON string (`JSON`).
    Json(String),
}

impl Value {
    /// Returns `true` if this value is [`Value::Null`].
    pub const fn is_null(&self) -> bool {
        matches!(self, Self::Null)
    }
}

impl From<bool> for Value {
    fn from(v: bool) -> Self {
        Self::Bool(v)
    }
}
impl From<i8> for Value {
    fn from(v: i8) -> Self {
        Self::Int(i64::from(v))
    }
}
impl From<i16> for Value {
    fn from(v: i16) -> Self {
        Self::Int(i64::from(v))
    }
}
impl From<i32> for Value {
    fn from(v: i32) -> Self {
        Self::Int(i64::from(v))
    }
}
impl From<i64> for Value {
    fn from(v: i64) -> Self {
        Self::Int(v)
    }
}
impl From<i128> for Value {
    fn from(v: i128) -> Self {
        Self::Int128(v)
    }
}
impl From<u8> for Value {
    fn from(v: u8) -> Self {
        Self::Uint(u64::from(v))
    }
}
impl From<u16> for Value {
    fn from(v: u16) -> Self {
        Self::Uint(u64::from(v))
    }
}
impl From<u32> for Value {
    fn from(v: u32) -> Self {
        Self::Uint(u64::from(v))
    }
}
impl From<u64> for Value {
    fn from(v: u64) -> Self {
        Self::Uint(v)
    }
}
impl From<u128> for Value {
    fn from(v: u128) -> Self {
        Self::Uint128(v)
    }
}
impl From<f32> for Value {
    fn from(v: f32) -> Self {
        Self::Float32(v)
    }
}
impl From<f64> for Value {
    fn from(v: f64) -> Self {
        Self::Float64(v)
    }
}
impl From<Decimal> for Value {
    fn from(v: Decimal) -> Self {
        Self::Decimal(v)
    }
}
impl From<&str> for Value {
    fn from(v: &str) -> Self {
        Self::String(v.to_string())
    }
}
impl From<String> for Value {
    fn from(v: String) -> Self {
        Self::String(v)
    }
}
impl From<Vec<u8>> for Value {
    fn from(v: Vec<u8>) -> Self {
        Self::Bytes(v)
    }
}
impl From<&[u8]> for Value {
    fn from(v: &[u8]) -> Self {
        Self::Bytes(v.to_vec())
    }
}
impl From<CoordinatorDate> for Value {
    fn from(v: CoordinatorDate) -> Self {
        Self::Date(v)
    }
}
impl From<CoordinatorTime> for Value {
    fn from(v: CoordinatorTime) -> Self {
        Self::Time(v)
    }
}
impl From<CoordinatorDateTime> for Value {
    fn from(v: CoordinatorDateTime) -> Self {
        Self::DateTime(v)
    }
}
impl From<Uuid> for Value {
    fn from(v: Uuid) -> Self {
        Self::Uuid(v)
    }
}
impl<T: Into<Value>> From<Option<T>> for Value {
    fn from(v: Option<T>) -> Self {
        match v {
            Some(inner) => inner.into(),
            None => Self::Null,
        }
    }
}
impl From<Vec<Value>> for Value {
    fn from(v: Vec<Value>) -> Self {
        Self::Array(v)
    }
}

#[cfg(feature = "serde")]
mod serde_impls {
    use super::{CoordinatorDate, CoordinatorDateTime, CoordinatorTime, Decimal, Uuid};
    use serde::de::{self, Deserialize, Deserializer, Visitor};
    use serde::ser::{Serialize, Serializer};
    use std::fmt;

    impl Serialize for Decimal {
        fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
            serializer.serialize_str(self.as_str())
        }
    }

    impl<'de> Deserialize<'de> for Decimal {
        fn deserialize<D: Deserializer<'de>>(
            deserializer: D,
        ) -> std::result::Result<Self, D::Error> {
            struct DecimalVisitor;
            impl Visitor<'_> for DecimalVisitor {
                type Value = Decimal;
                fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                    f.write_str("a fixed-point decimal string or number")
                }
                fn visit_str<E: de::Error>(self, v: &str) -> std::result::Result<Decimal, E> {
                    Decimal::parse(v).map_err(E::custom)
                }
                fn visit_i64<E: de::Error>(self, v: i64) -> std::result::Result<Decimal, E> {
                    Decimal::parse(&v.to_string()).map_err(E::custom)
                }
                fn visit_u64<E: de::Error>(self, v: u64) -> std::result::Result<Decimal, E> {
                    Decimal::parse(&v.to_string()).map_err(E::custom)
                }
                fn visit_f64<E: de::Error>(self, v: f64) -> std::result::Result<Decimal, E> {
                    if !v.is_finite() {
                        return Err(E::custom("non-finite float cannot be parsed as Decimal"));
                    }
                    Decimal::parse(&v.to_string()).map_err(E::custom)
                }
            }
            deserializer.deserialize_any(DecimalVisitor)
        }
    }

    impl Serialize for CoordinatorDate {
        fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
            serializer.serialize_str(&self.to_string())
        }
    }

    impl<'de> Deserialize<'de> for CoordinatorDate {
        fn deserialize<D: Deserializer<'de>>(
            deserializer: D,
        ) -> std::result::Result<Self, D::Error> {
            let s = String::deserialize(deserializer)?;
            CoordinatorDate::parse(&s).map_err(de::Error::custom)
        }
    }

    impl Serialize for CoordinatorTime {
        fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
            serializer.serialize_str(self.as_str())
        }
    }

    impl<'de> Deserialize<'de> for CoordinatorTime {
        fn deserialize<D: Deserializer<'de>>(
            deserializer: D,
        ) -> std::result::Result<Self, D::Error> {
            let s = String::deserialize(deserializer)?;
            CoordinatorTime::parse(&s).map_err(de::Error::custom)
        }
    }

    impl Serialize for CoordinatorDateTime {
        fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
            serializer.serialize_str(self.as_str())
        }
    }

    impl<'de> Deserialize<'de> for CoordinatorDateTime {
        fn deserialize<D: Deserializer<'de>>(
            deserializer: D,
        ) -> std::result::Result<Self, D::Error> {
            let s = String::deserialize(deserializer)?;
            CoordinatorDateTime::parse(&s).map_err(de::Error::custom)
        }
    }

    impl Serialize for Uuid {
        fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
            serializer.serialize_str(&self.to_string())
        }
    }

    impl<'de> Deserialize<'de> for Uuid {
        fn deserialize<D: Deserializer<'de>>(
            deserializer: D,
        ) -> std::result::Result<Self, D::Error> {
            let s = String::deserialize(deserializer)?;
            Uuid::parse(&s).map_err(de::Error::custom)
        }
    }
}
