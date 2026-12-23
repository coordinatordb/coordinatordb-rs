//! Safe composable SQL fragments ([`SqlFragment`]) and fluent deferred-error query
//! construction ([`SqlBuilder`]).
//!
//! Use [`SqlFragment`] and [`SqlBuilder`] whenever queries have dynamic structure — such as
//! variable table/column identifiers, optional `WHERE` filters, boolean `AND`/`OR` trees, or
//! `IN (...)` value lists — without risking SQL injection.
//!
//! Because [`SqlFragment`] implements [`Deref<Target = str>`](std::ops::Deref),
//! [`AsRef<str>`](AsRef), and [`Display`](fmt::Display), a `&SqlFragment` can be passed directly
//! to [`crate::Client::query`], [`crate::Client::exec`], [`crate::Client::export`],
//! [`crate::Session::query`], [`crate::Tx::query`], or [`crate::Executor::query`] with zero extra
//! conversion.
//!
//! # Examples
//!
//! ```
//! use coordinatordb::{SqlBuilder, SqlFragment};
//!
//! # fn main() -> coordinatordb::Result<()> {
//! let status_filter = SqlBuilder::new()
//!     .push_ident("status")
//!     .push(" IN (")
//!     .push_list(["paid", "settled"])
//!     .push(")")
//!     .build()?;
//!
//! let min_amount = SqlBuilder::new()
//!     .push_ident("amount")
//!     .push(" >= ")
//!     .push_value(100u64)
//!     .build()?;
//!
//! let query = SqlBuilder::new()
//!     .push("SELECT ")
//!     .push_ident("id")
//!     .push(" FROM ")
//!     .push_qualified_ident(["analytics", "orders"])
//!     .push_where([status_filter, SqlFragment::empty(), min_amount])
//!     .push(" ORDER BY ")
//!     .push_ident("id")
//!     .build()?;
//!
//! assert_eq!(
//!     query.as_str(),
//!     r#"SELECT "id" FROM "analytics"."orders" WHERE ("status" IN ('paid', 'settled')) AND ("amount" >= 100) ORDER BY "id""#
//! );
//! # Ok(())
//! # }
//! ```

use std::borrow::Borrow;
use std::fmt;
use std::ops::Deref;

use crate::error::{Error, Result};
use crate::sql::{format_sql_literal, quote_identifier};
use crate::types::Value;

/// An immutable, safely-composed SQL fragment.
///
/// [`SqlFragment`] dereferences to `str` (`&frag` coerces to `&str`), so it can be passed
/// directly to [`crate::Client::query`], [`crate::Client::exec`], [`crate::Client::export`],
/// [`crate::Session`], [`crate::Tx`], and [`crate::Executor`] methods:
///
/// ```no_run
/// use coordinatordb::{Client, SqlBuilder};
///
/// # async fn example(db: &Client) -> coordinatordb::Result<()> {
/// let frag = SqlBuilder::new()
///     .push("SELECT * FROM ")
///     .push_ident("events")
///     .push(" WHERE ")
///     .push_ident("kind")
///     .push(" = ")
///     .push_value("click")
///     .build()?;
///
/// let rows = db.query(&frag).await?.all().await?;
/// println!("matched {} rows", rows.len());
/// # Ok(())
/// # }
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SqlFragment {
    sql: String,
}

impl SqlFragment {
    /// Creates an empty [`SqlFragment`].
    ///
    /// Empty fragments are automatically ignored by [`SqlFragment::join`],
    /// [`SqlFragment::and`], [`SqlFragment::or`], and [`SqlFragment::where_clause`].
    ///
    /// # Examples
    ///
    /// ```
    /// use coordinatordb::SqlFragment;
    ///
    /// let empty = SqlFragment::empty();
    /// assert!(empty.is_empty());
    /// assert_eq!(empty.as_str(), "");
    /// ```
    pub fn empty() -> Self {
        Self { sql: String::new() }
    }

    /// Creates a [`SqlFragment`] from trusted raw SQL text without escaping.
    ///
    /// Only pass trusted SQL keywords, clauses, or expressions — never untrusted user input.
    /// Use [`SqlFragment::ident`] for dynamic identifiers and [`SqlFragment::value`] for values.
    ///
    /// # Examples
    ///
    /// ```
    /// use coordinatordb::SqlFragment;
    ///
    /// let frag = SqlFragment::raw("SELECT 1");
    /// assert_eq!(frag.as_str(), "SELECT 1");
    /// ```
    pub fn raw(sql: impl Into<String>) -> Self {
        Self { sql: sql.into() }
    }

    /// Safely quotes a single SQL identifier via [`crate::sql::quote_identifier`] (escaping both
    /// `\` and `"`).
    ///
    /// Returns [`Error::InvalidConfig`] if `name` is empty or contains only whitespace.
    ///
    /// # Examples
    ///
    /// ```
    /// use coordinatordb::SqlFragment;
    ///
    /// # fn main() -> coordinatordb::Result<()> {
    /// let col = SqlFragment::ident("user_id")?;
    /// assert_eq!(col.as_str(), r#""user_id""#);
    ///
    /// let tricky = SqlFragment::ident(r#"a\"b"#)?;
    /// assert_eq!(tricky.as_str(), r#""a\\""b""#);
    ///
    /// assert!(SqlFragment::ident("   ").is_err());
    /// # Ok(())
    /// # }
    /// ```
    pub fn ident(name: &str) -> Result<Self> {
        if name.trim().is_empty() {
            return Err(Error::InvalidConfig(
                "SQL identifier cannot be empty or whitespace".to_string(),
            ));
        }
        Ok(Self {
            sql: quote_identifier(name),
        })
    }

    /// Safely quotes a dot-separated qualified identifier (e.g. `database.table` or
    /// `database.table.column`).
    ///
    /// Requires at least one part and rejects any empty or whitespace-only part with
    /// [`Error::InvalidConfig`]. Each part is quoted via [`crate::sql::quote_identifier`].
    ///
    /// # Examples
    ///
    /// ```
    /// use coordinatordb::SqlFragment;
    ///
    /// # fn main() -> coordinatordb::Result<()> {
    /// let table = SqlFragment::qualified_ident(["analytics", "events"])?;
    /// assert_eq!(table.as_str(), r#""analytics"."events""#);
    ///
    /// assert!(SqlFragment::qualified_ident::<_, &str>([]).is_err());
    /// assert!(SqlFragment::qualified_ident(["analytics", ""]).is_err());
    /// # Ok(())
    /// # }
    /// ```
    pub fn qualified_ident<I, S>(parts: I) -> Result<Self>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let mut out = String::new();
        let mut count = 0usize;
        for part in parts {
            let s = part.as_ref();
            if s.trim().is_empty() {
                return Err(Error::InvalidConfig(
                    "qualified SQL identifier part cannot be empty or whitespace".to_string(),
                ));
            }
            if count > 0 {
                out.push('.');
            }
            out.push_str(&quote_identifier(s));
            count += 1;
        }
        if count == 0 {
            return Err(Error::InvalidConfig(
                "qualified SQL identifier requires at least one part".to_string(),
            ));
        }
        Ok(Self { sql: out })
    }

    /// Formats a [`Value`] as an exact CoordinatorDB SQL literal via
    /// [`crate::sql::format_sql_literal`].
    ///
    /// # Examples
    ///
    /// ```
    /// use coordinatordb::SqlFragment;
    ///
    /// # fn main() -> coordinatordb::Result<()> {
    /// assert_eq!(SqlFragment::value("O'Reilly")?.as_str(), r"'O\'Reilly'");
    /// assert_eq!(SqlFragment::value(42u64)?.as_str(), "42");
    /// assert_eq!(SqlFragment::value(Option::<i64>::None)?.as_str(), "NULL");
    /// # Ok(())
    /// # }
    /// ```
    pub fn value(value: impl Into<Value>) -> Result<Self> {
        let literal = format_sql_literal(&value.into())?;
        Ok(Self { sql: literal })
    }

    /// Formats a non-empty sequence of [`Value`]s as a comma-separated SQL literal list
    /// (for example, inside `IN (...)`).
    ///
    /// Returns [`Error::InvalidConfig`] if `values` is empty (preventing invalid `IN ()` SQL).
    ///
    /// # Examples
    ///
    /// ```
    /// use coordinatordb::SqlFragment;
    ///
    /// # fn main() -> coordinatordb::Result<()> {
    /// let ids = SqlFragment::list([1u64, 2, 3])?;
    /// assert_eq!(ids.as_str(), "1, 2, 3");
    ///
    /// assert!(SqlFragment::list(Vec::<u64>::new()).is_err());
    /// # Ok(())
    /// # }
    /// ```
    pub fn list<I, V>(values: I) -> Result<Self>
    where
        I: IntoIterator<Item = V>,
        V: Into<Value>,
    {
        let mut out = String::new();
        let mut count = 0usize;
        for v in values {
            let literal = format_sql_literal(&v.into())?;
            if count > 0 {
                out.push_str(", ");
            }
            out.push_str(&literal);
            count += 1;
        }
        if count == 0 {
            return Err(Error::InvalidConfig(
                "SQL value list cannot be empty".to_string(),
            ));
        }
        Ok(Self { sql: out })
    }

    /// Joins non-empty [`SqlFragment`]s with `sep`, skipping any empty fragments.
    ///
    /// Returns [`SqlFragment::empty`] if all input fragments are empty.
    ///
    /// # Examples
    ///
    /// ```
    /// use coordinatordb::SqlFragment;
    ///
    /// # fn main() -> coordinatordb::Result<()> {
    /// let cols = SqlFragment::join(
    ///     [
    ///         SqlFragment::ident("id")?,
    ///         SqlFragment::empty(),
    ///         SqlFragment::ident("name")?,
    ///     ],
    ///     ", ",
    /// );
    /// assert_eq!(cols.as_str(), r#""id", "name""#);
    /// # Ok(())
    /// # }
    /// ```
    pub fn join<I>(parts: I, sep: &str) -> Self
    where
        I: IntoIterator<Item = SqlFragment>,
    {
        let mut out = String::new();
        let mut first = true;
        for part in parts {
            if part.is_empty() {
                continue;
            }
            if !first {
                out.push_str(sep);
            }
            out.push_str(&part.sql);
            first = false;
        }
        Self { sql: out }
    }

    /// Combines non-empty boolean condition fragments with ` AND `.
    ///
    /// Empty fragments are skipped. When more than one non-empty condition is present, each
    /// condition is wrapped in parentheses `(...)` to preserve operator precedence (for example
    /// when combining an [`SqlFragment::or`] branch with another predicate).
    ///
    /// # Examples
    ///
    /// ```
    /// use coordinatordb::SqlFragment;
    ///
    /// let or_group = SqlFragment::or([
    ///     SqlFragment::raw("a = 1"),
    ///     SqlFragment::raw("b = 2"),
    /// ]);
    /// let combined = SqlFragment::and([
    ///     or_group,
    ///     SqlFragment::empty(),
    ///     SqlFragment::raw("c = 3"),
    /// ]);
    /// assert_eq!(combined.as_str(), "((a = 1) OR (b = 2)) AND (c = 3)");
    /// ```
    pub fn and<I>(conds: I) -> Self
    where
        I: IntoIterator<Item = SqlFragment>,
    {
        combine_boolean(conds, " AND ")
    }

    /// Combines non-empty boolean condition fragments with ` OR `.
    ///
    /// Empty fragments are skipped. When more than one non-empty condition is present, each
    /// condition is wrapped in parentheses `(...)` to preserve operator precedence.
    ///
    /// # Examples
    ///
    /// ```
    /// use coordinatordb::SqlFragment;
    ///
    /// let single = SqlFragment::or([SqlFragment::empty(), SqlFragment::raw("a = 1")]);
    /// assert_eq!(single.as_str(), "a = 1");
    ///
    /// let multi = SqlFragment::or([SqlFragment::raw("a = 1"), SqlFragment::raw("b = 2")]);
    /// assert_eq!(multi.as_str(), "(a = 1) OR (b = 2)");
    /// ```
    pub fn or<I>(conds: I) -> Self
    where
        I: IntoIterator<Item = SqlFragment>,
    {
        combine_boolean(conds, " OR ")
    }

    /// Builds a `WHERE ...` clause from condition fragments combined with [`SqlFragment::and`].
    ///
    /// Returns [`SqlFragment::empty`] if all conditions are empty (so callers can compose optional
    /// filters without emitting a dangling `WHERE`).
    ///
    /// # Examples
    ///
    /// ```
    /// use coordinatordb::SqlFragment;
    ///
    /// let none = SqlFragment::where_clause([SqlFragment::empty()]);
    /// assert!(none.is_empty());
    ///
    /// let active = SqlFragment::where_clause([
    ///     SqlFragment::raw("active = true"),
    ///     SqlFragment::raw("age >= 18"),
    /// ]);
    /// assert_eq!(active.as_str(), "WHERE (active = true) AND (age >= 18)");
    /// ```
    pub fn where_clause<I>(conds: I) -> Self
    where
        I: IntoIterator<Item = SqlFragment>,
    {
        let combined = Self::and(conds);
        if combined.is_empty() {
            Self::empty()
        } else {
            Self {
                sql: format!("WHERE {}", combined.sql),
            }
        }
    }

    /// Returns the underlying SQL string slice.
    #[inline]
    pub fn as_str(&self) -> &str {
        &self.sql
    }

    /// Returns `true` if this fragment contains no SQL text.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.sql.is_empty()
    }

    /// Consumes this fragment and returns the owned SQL `String`.
    #[inline]
    pub fn into_sql(self) -> String {
        self.sql
    }
}

impl Deref for SqlFragment {
    type Target = str;

    #[inline]
    fn deref(&self) -> &Self::Target {
        &self.sql
    }
}

impl AsRef<str> for SqlFragment {
    #[inline]
    fn as_ref(&self) -> &str {
        &self.sql
    }
}

impl fmt::Display for SqlFragment {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.sql)
    }
}

impl From<SqlFragment> for String {
    #[inline]
    fn from(fragment: SqlFragment) -> Self {
        fragment.sql
    }
}

fn combine_boolean<I>(conds: I, op: &str) -> SqlFragment
where
    I: IntoIterator<Item = SqlFragment>,
{
    let non_empty: Vec<SqlFragment> = conds.into_iter().filter(|c| !c.is_empty()).collect();
    match non_empty.len() {
        0 => SqlFragment::empty(),
        1 => non_empty.into_iter().next().unwrap_or_default(),
        _ => {
            let mut out = String::new();
            for (i, cond) in non_empty.into_iter().enumerate() {
                if i > 0 {
                    out.push_str(op);
                }
                out.push('(');
                out.push_str(&cond.sql);
                out.push(')');
            }
            SqlFragment { sql: out }
        }
    }
}

/// Deferred-error fluent builder for safely assembling [`SqlFragment`]s.
///
/// Every `push_*` method returns `&mut Self`, allowing both single-expression chains ending in
/// [`SqlBuilder::build`] and multi-step conditional assembly ending in [`SqlBuilder::build`] or
/// [`SqlBuilder::into_fragment`].
///
/// Validation errors (such as an empty identifier or empty value list) are recorded on the first
/// failure and returned when [`SqlBuilder::build`] or [`SqlBuilder::into_fragment`] is called.
///
/// # Examples
///
/// Single-expression fluent chain:
///
/// ```
/// use coordinatordb::SqlBuilder;
///
/// # fn main() -> coordinatordb::Result<()> {
/// let frag = SqlBuilder::new()
///     .push("SELECT ")
///     .push_ident("email")
///     .push(" FROM ")
///     .push_qualified_ident(["app", "users"])
///     .push(" WHERE ")
///     .push_ident("id")
///     .push(" IN (")
///     .push_list([1u64, 2, 3])
///     .push(")")
///     .build()?;
///
/// assert_eq!(
///     frag.as_str(),
///     r#"SELECT "email" FROM "app"."users" WHERE "id" IN (1, 2, 3)"#
/// );
/// # Ok(())
/// # }
/// ```
///
/// Multi-step conditional construction:
///
/// ```
/// use coordinatordb::{SqlBuilder, SqlFragment};
///
/// # fn main() -> coordinatordb::Result<()> {
/// let tag_filter: Option<&str> = Some("rust");
/// let mut conds = Vec::new();
/// if let Some(tag) = tag_filter {
///     conds.push(
///         SqlBuilder::new()
///             .push_ident("tag")
///             .push(" = ")
///             .push_value(tag)
///             .build()?,
///     );
/// }
///
/// let mut b = SqlBuilder::from_raw("SELECT * FROM ");
/// b.push_ident("articles").push_where(conds);
/// let frag = b.into_fragment()?;
/// assert_eq!(frag.as_str(), r#"SELECT * FROM "articles" WHERE "tag" = 'rust'"#);
/// # Ok(())
/// # }
/// ```
#[derive(Debug, Clone, Default)]
pub struct SqlBuilder {
    sql: String,
    err: Option<String>,
}

impl SqlBuilder {
    /// Creates an empty [`SqlBuilder`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a [`SqlBuilder`] initialized with trusted raw SQL text.
    pub fn from_raw(sql: impl Into<String>) -> Self {
        Self {
            sql: sql.into(),
            err: None,
        }
    }

    /// Appends trusted raw SQL text verbatim.
    pub fn push(&mut self, raw: &str) -> &mut Self {
        if self.err.is_none() {
            self.sql.push_str(raw);
        }
        self
    }

    /// Appends an existing [`SqlFragment`] (accepts either owned `SqlFragment` or `&SqlFragment`).
    pub fn push_fragment(&mut self, fragment: impl Borrow<SqlFragment>) -> &mut Self {
        if self.err.is_none() {
            self.sql.push_str(fragment.borrow().as_str());
        }
        self
    }

    /// Quotes and appends a single SQL identifier via [`SqlFragment::ident`].
    ///
    /// Records [`Error::InvalidConfig`] if `name` is empty or whitespace-only.
    pub fn push_ident(&mut self, name: &str) -> &mut Self {
        if self.err.is_none() {
            match SqlFragment::ident(name) {
                Ok(frag) => self.sql.push_str(&frag.sql),
                Err(e) => self.record_error(e),
            }
        }
        self
    }

    /// Quotes and appends a dot-separated qualified SQL identifier via
    /// [`SqlFragment::qualified_ident`].
    ///
    /// Records [`Error::InvalidConfig`] if `parts` is empty or contains an empty/whitespace part.
    pub fn push_qualified_ident<I, S>(&mut self, parts: I) -> &mut Self
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        if self.err.is_none() {
            match SqlFragment::qualified_ident(parts) {
                Ok(frag) => self.sql.push_str(&frag.sql),
                Err(e) => self.record_error(e),
            }
        }
        self
    }

    /// Formats and appends a [`Value`] SQL literal via [`SqlFragment::value`].
    pub fn push_value(&mut self, value: impl Into<Value>) -> &mut Self {
        if self.err.is_none() {
            match SqlFragment::value(value) {
                Ok(frag) => self.sql.push_str(&frag.sql),
                Err(e) => self.record_error(e),
            }
        }
        self
    }

    /// Formats and appends a non-empty comma-separated list of [`Value`] literals via
    /// [`SqlFragment::list`].
    ///
    /// Records [`Error::InvalidConfig`] if `values` is empty.
    pub fn push_list<I, V>(&mut self, values: I) -> &mut Self
    where
        I: IntoIterator<Item = V>,
        V: Into<Value>,
    {
        if self.err.is_none() {
            match SqlFragment::list(values) {
                Ok(frag) => self.sql.push_str(&frag.sql),
                Err(e) => self.record_error(e),
            }
        }
        self
    }

    /// Appends a [`SqlFragment::where_clause`] built from `conds`.
    ///
    /// If the resulting clause is non-empty and the builder already contains SQL that does not
    /// end with whitespace, a single space `' '` is automatically inserted before `WHERE `.
    /// If all conditions are empty, nothing is appended.
    pub fn push_where<I>(&mut self, conds: I) -> &mut Self
    where
        I: IntoIterator<Item = SqlFragment>,
    {
        if self.err.is_none() {
            let clause = SqlFragment::where_clause(conds);
            if !clause.is_empty() {
                if !self.sql.is_empty() && !self.sql.ends_with(char::is_whitespace) {
                    self.sql.push(' ');
                }
                self.sql.push_str(&clause.sql);
            }
        }
        self
    }

    /// Appends non-empty conditions combined with [`SqlFragment::and`].
    pub fn push_and<I>(&mut self, conds: I) -> &mut Self
    where
        I: IntoIterator<Item = SqlFragment>,
    {
        if self.err.is_none() {
            let combined = SqlFragment::and(conds);
            self.sql.push_str(&combined.sql);
        }
        self
    }

    /// Appends non-empty conditions combined with [`SqlFragment::or`].
    pub fn push_or<I>(&mut self, conds: I) -> &mut Self
    where
        I: IntoIterator<Item = SqlFragment>,
    {
        if self.err.is_none() {
            let combined = SqlFragment::or(conds);
            self.sql.push_str(&combined.sql);
        }
        self
    }

    /// Returns `true` if no SQL text has been pushed yet.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.sql.is_empty()
    }

    /// Builds a [`SqlFragment`] by cloning the accumulated SQL, or returns the first deferred
    /// validation error recorded during construction.
    pub fn build(&self) -> Result<SqlFragment> {
        if let Some(msg) = &self.err {
            return Err(Error::InvalidConfig(msg.clone()));
        }
        Ok(SqlFragment {
            sql: self.sql.clone(),
        })
    }

    /// Consumes the builder and returns the accumulated [`SqlFragment`] without cloning, or
    /// returns the first deferred validation error recorded during construction.
    pub fn into_fragment(self) -> Result<SqlFragment> {
        if let Some(msg) = self.err {
            return Err(Error::InvalidConfig(msg));
        }
        Ok(SqlFragment { sql: self.sql })
    }

    fn record_error(&mut self, err: Error) {
        if self.err.is_none() {
            let msg = match err {
                Error::InvalidConfig(m) => m,
                other => other.to_string(),
            };
            self.err = Some(msg);
        }
    }
}
