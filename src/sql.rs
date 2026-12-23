//! Quote- and comment-aware CoordinatorDB SQL lexer, identifier quoting,
//! `FORMAT` injection, `USE <db>` detection, `?` placeholder binding,
//! and exact SQL literal / HTTP `param_*` encoding.
//!
//! Lexical rules mirror `database/crates/coordinator-sql/src/token.rs`.

use std::fmt::Write as _;

use crate::error::{Error, Result};
use crate::format::Format;
use crate::types::Value;

/// Safely quotes a SQL identifier for CoordinatorDB (`"..."`), escaping BOTH `\` and `"`.
///
/// CoordinatorDB's lexer (`token.rs::quoted_ident`) interprets backslash escapes inside
/// double-quoted identifiers, so escaping only `"` without `\` would allow breaking out
/// of the identifier via `a\"; ...`.
///
/// For composable query construction, see [`crate::SqlFragment::ident`] and [`crate::SqlBuilder`].
///
/// # Examples
///
/// ```
/// use coordinatordb::sql::quote_identifier;
///
/// assert_eq!(quote_identifier("events"), r#""events""#);
/// assert_eq!(quote_identifier(r#"a\"b"#), r#""a\\""b""#);
/// ```
pub fn quote_identifier(name: &str) -> String {
    let mut out = String::with_capacity(name.len() + 2);
    out.push('"');
    for ch in name.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\"\""),
            other => out.push(other),
        }
    }
    out.push('"');
    out
}

/// Skips a single-, double-, or backtick-quoted SQL token starting at `start`,
/// honoring BOTH backslash escapes (`\'`, `\"`, `` \` ``, `\\`) and doubled quotes (`''`, `""`, `` `` ``).
pub(crate) fn skip_quoted(bytes: &[u8], start: usize) -> usize {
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

/// Attempts to skip a dollar-quoted string (`$$...$$` or `$tag$...$tag$` where `tag` matches `[A-Za-z0-9_]*`).
pub(crate) fn skip_dollar_quoted(bytes: &[u8], start: usize) -> Option<usize> {
    if bytes.get(start) != Some(&b'$') {
        return None;
    }
    let mut i = start + 1;
    while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
        i += 1;
    }
    if i >= bytes.len() || bytes[i] != b'$' {
        return None;
    }
    let tag = &bytes[start..=i];
    let mut pos = i + 1;
    while pos + tag.len() <= bytes.len() {
        if &bytes[pos..pos + tag.len()] == tag {
            return Some(pos + tag.len());
        }
        pos += 1;
    }
    Some(bytes.len())
}

/// Skips a line comment (`-- ...`, `#! ...`, or `#  ...`) starting at `start`.
///
/// Per `coordinator-sql/src/token.rs`, `#` only begins a line comment when followed by `!` or ASCII space `' '`.
pub(crate) fn skip_line_comment(bytes: &[u8], start: usize) -> Option<usize> {
    if start + 1 < bytes.len() && bytes[start] == b'-' && bytes[start + 1] == b'-' {
        let mut i = start + 2;
        while i < bytes.len() && bytes[i] != b'\n' {
            i += 1;
        }
        return Some(i);
    }
    if bytes.get(start) == Some(&b'#') && matches!(bytes.get(start + 1), Some(b'!') | Some(b' ')) {
        let mut i = start + 2;
        while i < bytes.len() && bytes[i] != b'\n' {
            i += 1;
        }
        return Some(i);
    }
    None
}

/// Skips a nested block comment (`/* ... /* ... */ ... */`) starting at `start`.
pub(crate) fn skip_block_comment(bytes: &[u8], start: usize) -> Option<usize> {
    if start + 1 >= bytes.len() || bytes[start] != b'/' || bytes[start + 1] != b'*' {
        return None;
    }
    let mut depth = 1usize;
    let mut i = start + 2;
    while i < bytes.len() && depth > 0 {
        if i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'*' {
            depth += 1;
            i += 2;
            continue;
        }
        if i + 1 < bytes.len() && bytes[i] == b'*' && bytes[i + 1] == b'/' {
            depth -= 1;
            i += 2;
            continue;
        }
        i += 1;
    }
    Some(i)
}

/// Skips whitespace and comments starting at `start`.
pub(crate) fn skip_ws_and_comments(bytes: &[u8], mut i: usize) -> usize {
    while i < bytes.len() {
        if bytes[i].is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if let Some(next) = skip_line_comment(bytes, i) {
            i = next;
            continue;
        }
        if let Some(next) = skip_block_comment(bytes, i) {
            i = next;
            continue;
        }
        break;
    }
    i
}

#[derive(Debug, Clone)]
struct WordToken {
    upper: String,
    start: usize,
    end: usize,
    depth: usize,
}

fn scan_top_level_words(sql: &str) -> Vec<WordToken> {
    let bytes = sql.as_bytes();
    let mut out = Vec::new();
    let mut i = 0usize;
    let mut depth = 0usize;
    while i < bytes.len() {
        let next = skip_ws_and_comments(bytes, i);
        if next != i {
            i = next;
            continue;
        }
        let b = bytes[i];
        match b {
            b'\'' | b'"' | b'`' => {
                i = skip_quoted(bytes, i);
            }
            b'$' => {
                if let Some(end) = skip_dollar_quoted(bytes, i) {
                    i = end;
                } else {
                    i += 1;
                }
            }
            b'(' => {
                depth += 1;
                i += 1;
            }
            b')' => {
                depth = depth.saturating_sub(1);
                i += 1;
            }
            b';' => {
                out.push(WordToken {
                    upper: ";".to_string(),
                    start: i,
                    end: i + 1,
                    depth,
                });
                i += 1;
            }
            b',' => {
                out.push(WordToken {
                    upper: ",".to_string(),
                    start: i,
                    end: i + 1,
                    depth,
                });
                i += 1;
            }
            _ if b.is_ascii_alphabetic() || b == b'_' => {
                let start = i;
                i += 1;
                while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                    i += 1;
                }
                out.push(WordToken {
                    upper: sql[start..i].to_ascii_uppercase(),
                    start,
                    end: i,
                    depth,
                });
            }
            _ => {
                i += 1;
            }
        }
    }
    out
}

/// Returns the leading SQL keyword (uppercase), skipping leading whitespace, comments, and opening `(`.
pub fn leading_keyword(sql: &str) -> String {
    let bytes = sql.as_bytes();
    let mut i = 0usize;
    loop {
        i = skip_ws_and_comments(bytes, i);
        if i < bytes.len() && bytes[i] == b'(' {
            i += 1;
            continue;
        }
        break;
    }
    if i >= bytes.len() || !(bytes[i].is_ascii_alphabetic() || bytes[i] == b'_') {
        return String::new();
    }
    let start = i;
    while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
        i += 1;
    }
    sql[start..i].to_ascii_uppercase()
}

/// Returns `true` if the SQL query is a result-producing statement (`SELECT`, `WITH ... SELECT`,
/// `SHOW`, `DESCRIBE`, `DESC`, `EXPLAIN`, `EXISTS`, `VALUES`, `TABLE`, `EXECUTE`, `CALL`, or
/// DML with a top-level `RETURNING` clause).
pub fn is_result_query(sql: &str) -> bool {
    let kw = leading_keyword(sql);
    match kw.as_str() {
        "SELECT" | "SHOW" | "DESCRIBE" | "DESC" | "EXPLAIN" | "EXISTS" | "VALUES" | "TABLE"
        | "EXECUTE" | "CALL" => true,
        "WITH" => {
            let tokens = scan_top_level_words(sql);
            for t in &tokens {
                if t.depth != 0 {
                    continue;
                }
                match t.upper.as_str() {
                    "SELECT" | "VALUES" | "TABLE" => return true,
                    "INSERT" | "REPLACE" | "UPDATE" | "DELETE" | "MERGE" => {
                        return has_top_level_returning(&tokens);
                    }
                    _ => {}
                }
            }
            false
        }
        "INSERT" | "REPLACE" | "UPDATE" | "DELETE" | "MERGE" => {
            let tokens = scan_top_level_words(sql);
            has_top_level_returning(&tokens)
        }
        _ => false,
    }
}

/// Returns `true` if the SQL statement is strictly read-only (safe for HTTP `GET`).
pub fn is_read_only_query(sql: &str) -> bool {
    let kw = leading_keyword(sql);
    match kw.as_str() {
        "SELECT" | "SHOW" | "DESCRIBE" | "DESC" | "EXPLAIN" | "EXISTS" | "VALUES" | "TABLE" => true,
        "WITH" => {
            let tokens = scan_top_level_words(sql);
            for t in &tokens {
                if t.depth != 0 {
                    continue;
                }
                match t.upper.as_str() {
                    "SELECT" | "VALUES" | "TABLE" => return true,
                    "INSERT" | "REPLACE" | "UPDATE" | "DELETE" | "MERGE" | "CREATE" | "DROP"
                    | "ALTER" => return false,
                    _ => {}
                }
            }
            false
        }
        _ => false,
    }
}

fn has_top_level_returning(tokens: &[WordToken]) -> bool {
    tokens
        .iter()
        .any(|t| t.depth == 0 && t.upper == "RETURNING")
}

/// Returns `true` when the SQL ends with an explicit top-level `FORMAT <format_name>` clause
/// (avoiding false positives on tables or aliases named `format`, such as `SELECT * FROM format t`).
pub fn has_trailing_format_clause(sql: &str) -> bool {
    trailing_format_clause_start(sql).is_some()
}

/// Returns the byte offset of a trailing top-level `FORMAT <fmt>` clause, if present.
pub(crate) fn trailing_format_clause_start(sql: &str) -> Option<usize> {
    let tokens = scan_top_level_words(sql);
    // Ignore trailing semicolons.
    let mut end = tokens.len();
    while end > 0 && tokens[end - 1].upper == ";" {
        end -= 1;
    }
    if end < 2 {
        return None;
    }
    let fmt_tok = &tokens[end - 2];
    let name_tok = &tokens[end - 1];
    if fmt_tok.depth != 0 || name_tok.depth != 0 || fmt_tok.upper != "FORMAT" {
        return None;
    }
    // Check that nothing unexpected sits between `FORMAT` and `<fmt>` (only whitespace/comments)
    // and nothing sits after `<fmt>` except whitespace, comments, or trailing `;`.
    let between = &sql[fmt_tok.end..name_tok.start];
    if skip_ws_and_comments(between.as_bytes(), 0) != between.len() {
        return None;
    }
    let after = &sql[name_tok.end..];
    let mut pos = 0usize;
    let ab = after.as_bytes();
    while pos < ab.len() {
        pos = skip_ws_and_comments(ab, pos);
        if pos < ab.len() && ab[pos] == b';' {
            pos += 1;
            continue;
        }
        break;
    }
    if pos != ab.len() {
        return None;
    }
    // Guard against qualified table names like `SELECT * FROM my_db.format t`.
    let before_fmt = sql[..fmt_tok.start].trim_end();
    if before_fmt.ends_with('.') {
        return None;
    }
    // Guard against `SELECT * FROM format t`, `JOIN format t`, `AS format t`, etc.
    if end >= 3 {
        let prev = &tokens[end - 3];
        if prev.depth == 0
            && matches!(
                prev.upper.as_str(),
                "FROM" | "JOIN" | "INTO" | "TABLE" | "UPDATE" | "AS" | "," | "DATABASE" | "SCHEMA"
            )
        {
            return None;
        }
    }
    Some(fmt_tok.start)
}

/// Strips trailing whitespace, comments (`--`, `#!`, `# `, `/* ... */`), and semicolons
/// from a SQL statement using the quote- and comment-aware lexer.
pub fn trim_trailing_semicolons(sql: &str) -> &str {
    let bytes = sql.as_bytes();
    let mut i = 0usize;
    let mut last_meaningful_end = 0usize;
    while i < bytes.len() {
        let next = skip_ws_and_comments(bytes, i);
        if next != i {
            i = next;
            continue;
        }
        match bytes[i] {
            b';' => {
                i += 1;
            }
            b'\'' | b'"' | b'`' => {
                i = skip_quoted(bytes, i);
                last_meaningful_end = i;
            }
            b'$' => {
                i = skip_dollar_quoted(bytes, i).unwrap_or(i + 1);
                last_meaningful_end = i;
            }
            _ => {
                i += 1;
                last_meaningful_end = i;
            }
        }
    }
    sql[..last_meaningful_end].trim()
}

/// Prepares a result-producing query with `\nFORMAT <format>` unless it already has an explicit
/// trailing `FORMAT` clause or is not a result-producing statement.
pub fn prepare_for_format(sql: &str, format: Format) -> String {
    if !is_result_query(sql) || has_trailing_format_clause(sql) {
        return sql.to_string();
    }
    let clean = trim_trailing_semicolons(sql);
    format!("{clean}\nFORMAT {}", format.as_str())
}

/// Prepares a result-producing query with `\nFORMAT tsv_with_column_names_and_types`.
pub fn prepare_for_tsv_with_types(sql: &str) -> String {
    prepare_for_format(sql, Format::TsvWithColumnNamesAndTypes)
}

/// Detects a standalone `USE <database>` statement and returns the unquoted database name.
pub fn parse_use_database(sql: &str) -> Option<String> {
    let bytes = sql.as_bytes();
    let mut i = skip_ws_and_comments(bytes, 0);
    if i + 3 > bytes.len() || !bytes[i..i + 3].eq_ignore_ascii_case(b"USE") {
        return None;
    }
    i += 3;
    if i >= bytes.len()
        || (!bytes[i].is_ascii_whitespace()
            && skip_line_comment(bytes, i).is_none()
            && skip_block_comment(bytes, i).is_none())
    {
        return None;
    }
    i = skip_ws_and_comments(bytes, i);
    if i >= bytes.len() {
        return None;
    }

    let (db_name, next_i) = if bytes[i] == b'"' || bytes[i] == b'`' {
        let quote = bytes[i];
        let end = skip_quoted(bytes, i);
        if end < i + 2 || bytes[end - 1] != quote {
            return None;
        }
        let unescaped = unescape_quoted_identifier(&sql[i + 1..end - 1], quote);
        (unescaped, end)
    } else if bytes[i].is_ascii_alphabetic() || bytes[i] == b'_' {
        let start = i;
        i += 1;
        while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
            i += 1;
        }
        (sql[start..i].to_string(), i)
    } else {
        return None;
    };

    // Only trailing whitespace, comments, and optional semicolons may follow.
    let mut pos = next_i;
    while pos < bytes.len() {
        pos = skip_ws_and_comments(bytes, pos);
        if pos < bytes.len() && bytes[pos] == b';' {
            pos += 1;
            continue;
        }
        break;
    }
    if pos != bytes.len() || db_name.is_empty() {
        return None;
    }
    Some(db_name)
}

fn unescape_quoted_identifier(inner: &str, quote: u8) -> String {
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

/// Counts top-level positional `?` placeholders outside quotes, dollar-quotes, and comments.
pub fn count_placeholders(sql: &str) -> usize {
    let bytes = sql.as_bytes();
    let mut count = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        if let Some(end) = skip_line_comment(bytes, i) {
            i = end;
            continue;
        }
        if let Some(end) = skip_block_comment(bytes, i) {
            i = end;
            continue;
        }
        match bytes[i] {
            b'\'' | b'"' | b'`' => i = skip_quoted(bytes, i),
            b'$' => {
                if let Some(end) = skip_dollar_quoted(bytes, i) {
                    i = end;
                } else {
                    i += 1;
                }
            }
            b'?' => {
                count += 1;
                i += 1;
            }
            _ => i += 1,
        }
    }
    count
}

/// Replaces positional `?` placeholders outside quotes, dollar-quotes, and comments
/// with safe CoordinatorDB SQL literals via [`format_sql_literal`].
///
/// # Examples
///
/// ```
/// use coordinatordb::sql::bind_positional_args;
/// use coordinatordb::Value;
///
/// # fn main() -> coordinatordb::Result<()> {
/// let bound = bind_positional_args(
///     "SELECT '?' AS lit, * FROM events WHERE kind = ? AND id >= ?",
///     &[Value::from("O'Reilly"), Value::Uint(10)],
/// )?;
/// assert_eq!(
///     bound,
///     r"SELECT '?' AS lit, * FROM events WHERE kind = 'O\'Reilly' AND id >= 10"
/// );
/// # Ok(())
/// # }
/// ```
pub fn bind_positional_args(sql: &str, args: &[Value]) -> Result<String> {
    if args.is_empty() {
        return Ok(sql.to_string());
    }
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len() + args.len() * 8);
    let mut arg_idx = 0usize;
    let mut last_copy = 0usize;
    let mut i = 0usize;

    while i < bytes.len() {
        if let Some(end) = skip_line_comment(bytes, i) {
            i = end;
            continue;
        }
        if let Some(end) = skip_block_comment(bytes, i) {
            i = end;
            continue;
        }
        match bytes[i] {
            b'\'' | b'"' | b'`' => i = skip_quoted(bytes, i),
            b'$' => {
                if let Some(end) = skip_dollar_quoted(bytes, i) {
                    i = end;
                } else {
                    i += 1;
                }
            }
            b'?' => {
                if arg_idx >= args.len() {
                    return Err(Error::InvalidConfig(format!(
                        "SQL has more '?' placeholders than provided arguments ({})",
                        args.len()
                    )));
                }
                out.push_str(&sql[last_copy..i]);
                out.push_str(&format_sql_literal(&args[arg_idx])?);
                arg_idx += 1;
                i += 1;
                last_copy = i;
            }
            _ => i += 1,
        }
    }
    out.push_str(&sql[last_copy..]);
    if arg_idx != args.len() {
        return Err(Error::InvalidConfig(format!(
            "argument count mismatch: SQL has {arg_idx} '?' placeholders, got {} arguments",
            args.len()
        )));
    }
    Ok(out)
}

/// Normalizes an `INSERT INTO ...` header for streaming batch insertion with the given [`Format`].
///
/// Strips trailing semicolons, optional trailing `VALUES`, and any existing trailing `FORMAT <fmt>`
/// clause using UTF-8-safe byte offsets before appending `FORMAT <format>`.
pub fn normalize_batch_insert_sql(sql: &str, format: Format) -> Result<String> {
    if !format.is_input() {
        return Err(Error::InvalidConfig(format!(
            "format {:?} is not a valid input format for INSERT",
            format.as_str()
        )));
    }
    let mut clean = trim_trailing_semicolons(sql);
    if let Some(fmt_start) = trailing_format_clause_start(clean) {
        clean = clean[..fmt_start].trim_end();
    }
    // Strip optional trailing `VALUES` keyword (e.g. `INSERT INTO t (a, b) VALUES`).
    let tokens = scan_top_level_words(clean);
    if let Some(last) = tokens.last() {
        if last.depth == 0 && last.upper == "VALUES" && last.end == clean.len() {
            clean = clean[..last.start].trim_end();
        }
    }
    if leading_keyword(clean) != "INSERT" {
        return Err(Error::InvalidConfig(
            "batch SQL must start with INSERT".to_string(),
        ));
    }
    Ok(format!("{clean} FORMAT {}", format.as_str()))
}

/// Extracts an explicit column list from `INSERT INTO tbl (col1, col2)` if present,
/// ignoring `SETTINGS` and `VALUES` clauses and handling quoted/escaped identifiers.
pub fn extract_insert_column_list(sql: &str) -> Option<Vec<String>> {
    let bytes = sql.as_bytes();
    let mut i = skip_ws_and_comments(bytes, 0);
    // Expect INSERT [INTO] <table_ident>
    let kw_start = i;
    while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
        i += 1;
    }
    if !sql[kw_start..i].eq_ignore_ascii_case("INSERT") {
        return None;
    }
    i = skip_ws_and_comments(bytes, i);
    // Optional INTO
    if i + 4 <= bytes.len()
        && bytes[i..i + 4].eq_ignore_ascii_case(b"INTO")
        && (i + 4 == bytes.len() || !bytes[i + 4].is_ascii_alphanumeric())
    {
        i = skip_ws_and_comments(bytes, i + 4);
    }
    // Skip table identifier (optionally db.table)
    i = skip_ident_or_qualified(bytes, i);
    i = skip_ws_and_comments(bytes, i);
    if i >= bytes.len() || bytes[i] != b'(' {
        return None;
    }
    // Find matching ')'
    let start = i + 1;
    let mut depth = 1usize;
    i += 1;
    while i < bytes.len() && depth > 0 {
        if let Some(end) = skip_line_comment(bytes, i) {
            i = end;
            continue;
        }
        if let Some(end) = skip_block_comment(bytes, i) {
            i = end;
            continue;
        }
        match bytes[i] {
            b'\'' | b'"' | b'`' => i = skip_quoted(bytes, i),
            b'$' => i = skip_dollar_quoted(bytes, i).unwrap_or(i + 1),
            b'(' => {
                depth += 1;
                i += 1;
            }
            b')' => {
                depth -= 1;
                if depth == 0 {
                    break;
                }
                i += 1;
            }
            _ => i += 1,
        }
    }
    if depth != 0 {
        return None;
    }
    let inner = &sql[start..i];
    let mut cols = Vec::new();
    let ib = inner.as_bytes();
    let mut p = 0usize;
    let mut seg_start = 0usize;
    let mut d = 0usize;
    while p < ib.len() {
        if let Some(end) = skip_line_comment(ib, p) {
            p = end;
            continue;
        }
        if let Some(end) = skip_block_comment(ib, p) {
            p = end;
            continue;
        }
        match ib[p] {
            b'\'' | b'"' | b'`' => p = skip_quoted(ib, p),
            b'$' => p = skip_dollar_quoted(ib, p).unwrap_or(p + 1),
            b'(' => {
                d += 1;
                p += 1;
            }
            b')' => {
                d = d.saturating_sub(1);
                p += 1;
            }
            b',' if d == 0 => {
                if let Some(col) = parse_column_item(&inner[seg_start..p]) {
                    cols.push(col);
                }
                seg_start = p + 1;
                p += 1;
            }
            _ => p += 1,
        }
    }
    if let Some(col) = parse_column_item(&inner[seg_start..]) {
        cols.push(col);
    }
    if cols.is_empty() {
        None
    } else {
        Some(cols)
    }
}

fn skip_ident_or_qualified(bytes: &[u8], mut i: usize) -> usize {
    loop {
        i = skip_ws_and_comments(bytes, i);
        if i >= bytes.len() {
            return i;
        }
        if bytes[i] == b'"' || bytes[i] == b'`' {
            i = skip_quoted(bytes, i);
        } else if bytes[i].is_ascii_alphabetic() || bytes[i] == b'_' {
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
        } else {
            return i;
        }
        let next = skip_ws_and_comments(bytes, i);
        if next < bytes.len() && bytes[next] == b'.' {
            i = next + 1;
            continue;
        }
        return i;
    }
}

fn parse_column_item(seg: &str) -> Option<String> {
    let bytes = seg.as_bytes();
    let start = skip_ws_and_comments(bytes, 0);
    if start >= bytes.len() {
        return None;
    }
    let trimmed = seg[start..].trim();
    if trimmed.is_empty() {
        return None;
    }
    let tb = trimmed.as_bytes();
    if tb[0] == b'"' || tb[0] == b'`' {
        let end = skip_quoted(tb, 0);
        if end >= 2 {
            return Some(unescape_quoted_identifier(&trimmed[1..end - 1], tb[0]));
        }
    }
    Some(trimmed.to_string())
}

/// Encodes a [`Value`] as an exact CoordinatorDB SQL literal (`CLIENT_CONTRACT.md` §5.2).
///
/// # Examples
///
/// ```
/// use coordinatordb::sql::format_sql_literal;
/// use coordinatordb::{Decimal, Value};
///
/// # fn main() -> coordinatordb::Result<()> {
/// assert_eq!(format_sql_literal(&Value::Null)?, "NULL");
/// assert_eq!(format_sql_literal(&Value::from("it's"))?, r"'it\'s'");
/// assert_eq!(
///     format_sql_literal(&Value::Decimal(Decimal::parse("19.99")?))?,
///     "CAST('19.99' AS Decimal(4, 2))"
/// );
/// # Ok(())
/// # }
/// ```
pub fn format_sql_literal(value: &Value) -> Result<String> {
    match value {
        Value::Null => Ok("NULL".to_string()),
        Value::Bool(b) => Ok(if *b { "true" } else { "false" }.to_string()),
        Value::Int(v) => Ok(v.to_string()),
        Value::Uint(v) => Ok(v.to_string()),
        Value::Int128(v) => Ok(format!("to_int128('{v}')")),
        Value::Uint128(v) => Ok(format!("to_uint128('{v}')")),
        Value::BigInt(raw) => {
            let s = raw.trim();
            validate_bigint(s)?;
            if s.starts_with('-') {
                Ok(format!("to_int256('{s}')"))
            } else {
                Ok(format!("to_uint256('{s}')"))
            }
        }
        Value::Float32(v) => {
            if v.is_nan() {
                Ok("CAST('nan' AS Float32)".to_string())
            } else if v.is_infinite() {
                if v.is_sign_positive() {
                    Ok("CAST('inf' AS Float32)".to_string())
                } else {
                    Ok("CAST('-inf' AS Float32)".to_string())
                }
            } else {
                Ok(format_finite_f32(*v))
            }
        }
        Value::Float64(v) => {
            if v.is_nan() {
                Ok("CAST('nan' AS Float64)".to_string())
            } else if v.is_infinite() {
                if v.is_sign_positive() {
                    Ok("CAST('inf' AS Float64)".to_string())
                } else {
                    Ok("CAST('-inf' AS Float64)".to_string())
                }
            } else {
                Ok(format_finite_f64(*v))
            }
        }
        Value::Decimal(d) => {
            let (p, s) = d.precision_and_scale();
            if s > 0 || d.digit_count() > 15 {
                let prec = (d.digit_count() as u32).max(s + 1).max(p);
                Ok(format!("CAST('{}' AS Decimal({prec}, {s}))", d.as_str()))
            } else {
                Ok(d.as_str().to_string())
            }
        }
        Value::String(s) => Ok(quote_sql_string(s)),
        Value::Bytes(bytes) => {
            let mut out = String::with_capacity(14 + bytes.len() * 2);
            out.push_str("hex_decode('");
            for b in bytes {
                let _ = write!(out, "{b:02x}");
            }
            out.push_str("')");
            Ok(out)
        }
        Value::Date(d) => {
            let ymd = (d.year, d.month, d.day);
            if ((1970, 1, 1)..=(2149, 6, 6)).contains(&ymd) {
                Ok(format!("to_date('{d}')"))
            } else {
                Ok(format!("to_date32('{d}')"))
            }
        }
        Value::Time(t) => {
            if t.scale() == 0 {
                Ok(format!("CAST('{}' AS Time)", t.as_str()))
            } else {
                Ok(format!("CAST('{}' AS Time64({}))", t.as_str(), t.scale()))
            }
        }
        Value::DateTime(dt) => {
            if dt.scale() == 0 {
                let s = dt.as_str();
                if !s.starts_with('-')
                    && ("1970-01-01 00:00:00"..="2106-02-07 06:28:15").contains(&s)
                {
                    Ok(format!("CAST('{s}' AS DateTime('UTC'))"))
                } else {
                    Ok(format!("CAST('{s}' AS DateTime64(0, 'UTC'))"))
                }
            } else {
                Ok(format!(
                    "CAST('{}' AS DateTime64({}, 'UTC'))",
                    dt.as_str(),
                    dt.scale()
                ))
            }
        }
        Value::Uuid(u) => Ok(format!("to_uuid('{u}')")),
        Value::Array(items) => {
            let mut out = String::from("[");
            for (idx, item) in items.iter().enumerate() {
                if idx > 0 {
                    out.push_str(", ");
                }
                out.push_str(&format_sql_literal(item)?);
            }
            out.push(']');
            Ok(out)
        }
        Value::Map(entries) => {
            if entries.is_empty() {
                return Ok("map()".to_string());
            }
            let mut out = String::from("map(");
            for (idx, (k, v)) in entries.iter().enumerate() {
                if idx > 0 {
                    out.push_str(", ");
                }
                out.push_str(&format_sql_literal(k)?);
                out.push_str(", ");
                out.push_str(&format_sql_literal(v)?);
            }
            out.push(')');
            Ok(out)
        }
        Value::Tuple(items) => {
            if items.len() <= 1 {
                let mut out = String::from("tuple(");
                if let Some(item) = items.first() {
                    out.push_str(&format_sql_literal(item)?);
                }
                out.push(')');
                Ok(out)
            } else {
                let mut out = String::from("(");
                for (idx, item) in items.iter().enumerate() {
                    if idx > 0 {
                        out.push_str(", ");
                    }
                    out.push_str(&format_sql_literal(item)?);
                }
                out.push(')');
                Ok(out)
            }
        }
        Value::Json(raw) => Ok(quote_sql_string(raw)),
    }
}

/// Encodes a [`Value`] as an HTTP `param_<name>` query value (`CLIENT_CONTRACT.md` §5.3).
pub fn format_http_param(value: &Value) -> Result<String> {
    match value {
        Value::Null => Ok("\\N".to_string()),
        Value::Bool(b) => Ok(if *b { "true" } else { "false" }.to_string()),
        Value::Int(v) => Ok(v.to_string()),
        Value::Uint(v) => Ok(v.to_string()),
        Value::Int128(v) => Ok(v.to_string()),
        Value::Uint128(v) => Ok(v.to_string()),
        Value::BigInt(s) => {
            let trimmed = s.trim();
            validate_bigint(trimmed)?;
            Ok(trimmed.to_string())
        }
        Value::Float32(v) => Ok(format_param_f32(*v)),
        Value::Float64(v) => Ok(format_param_float(*v)),
        Value::Decimal(d) => Ok(d.as_str().to_string()),
        Value::String(s) => Ok(s.clone()),
        Value::Bytes(bytes) => String::from_utf8(bytes.clone()).map_err(|_| {
            Error::InvalidConfig(
                "non-UTF-8 binary bytes cannot be encoded in HTTP param_<name>; use SQL literal hex_decode(...) or FORMAT sql_values".into(),
            )
        }),
        Value::Date(d) => Ok(d.to_string()),
        Value::Time(t) => Ok(t.as_str().to_string()),
        Value::DateTime(dt) => Ok(dt.as_str().to_string()),
        Value::Uuid(u) => Ok(u.to_string()),
        Value::Array(items) => {
            let mut out = String::from("[");
            for (idx, item) in items.iter().enumerate() {
                if idx > 0 {
                    out.push(',');
                }
                out.push_str(&format_composite_param_item(item)?);
            }
            out.push(']');
            Ok(out)
        }
        Value::Map(entries) => {
            let mut out = String::from("{");
            for (idx, (k, v)) in entries.iter().enumerate() {
                if idx > 0 {
                    out.push(',');
                }
                out.push_str(&format_composite_param_item(k)?);
                out.push(':');
                out.push_str(&format_composite_param_item(v)?);
            }
            out.push('}');
            Ok(out)
        }
        Value::Tuple(items) => {
            let mut out = String::from("(");
            for (idx, item) in items.iter().enumerate() {
                if idx > 0 {
                    out.push(',');
                }
                out.push_str(&format_composite_param_item(item)?);
            }
            out.push(')');
            Ok(out)
        }
        Value::Json(raw) => Ok(raw.clone()),
    }
}

fn format_composite_param_item(value: &Value) -> Result<String> {
    match value {
        Value::Null => Ok("NULL".to_string()),
        Value::String(s) | Value::Json(s) => Ok(quote_sql_string(s)),
        Value::Bytes(bytes) => {
            let s = std::str::from_utf8(bytes).map_err(|_| {
                Error::InvalidConfig(
                    "non-UTF-8 binary bytes cannot be encoded in HTTP param_<name>; use SQL literal hex_decode(...) or FORMAT sql_values".into(),
                )
            })?;
            Ok(quote_sql_string(s))
        }
        Value::Date(d) => Ok(quote_sql_string(&d.to_string())),
        Value::Time(t) => Ok(quote_sql_string(t.as_str())),
        Value::DateTime(dt) => Ok(quote_sql_string(dt.as_str())),
        Value::Uuid(u) => Ok(quote_sql_string(&u.to_string())),
        other => format_http_param(other),
    }
}

/// Quotes a SQL string literal `'...'` escaping `\0`, `\b`, `\f`, `\n`, `\r`, `\t`, `\\`, `\'`.
pub fn quote_sql_string(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('\'');
    for ch in s.chars() {
        match ch {
            '\0' => out.push_str("\\0"),
            '\x08' => out.push_str("\\b"),
            '\x0c' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\\' => out.push_str("\\\\"),
            '\'' => out.push_str("\\'"),
            other => out.push(other),
        }
    }
    out.push('\'');
    out
}

fn format_finite_f32(v: f32) -> String {
    let s = v.to_string();
    if s == "-0" {
        "0".to_string()
    } else {
        s
    }
}

fn format_param_f32(v: f32) -> String {
    if v.is_nan() {
        "nan".to_string()
    } else if v.is_infinite() {
        if v.is_sign_positive() {
            "inf".to_string()
        } else {
            "-inf".to_string()
        }
    } else {
        format_finite_f32(v)
    }
}

fn format_finite_f64(v: f64) -> String {
    let s = v.to_string();
    if s == "-0" {
        "0".to_string()
    } else {
        s
    }
}

fn format_param_float(v: f64) -> String {
    if v.is_nan() {
        "nan".to_string()
    } else if v.is_infinite() {
        if v.is_sign_positive() {
            "inf".to_string()
        } else {
            "-inf".to_string()
        }
    } else {
        format_finite_f64(v)
    }
}

fn validate_bigint(s: &str) -> Result<()> {
    let unsigned = s.strip_prefix('-').unwrap_or(s);
    if unsigned.is_empty() || !unsigned.bytes().all(|b| b.is_ascii_digit()) {
        return Err(Error::InvalidConfig(format!("invalid integer {s:?}")));
    }
    Ok(())
}
