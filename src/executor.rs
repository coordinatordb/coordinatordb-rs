//! Unified 5-operation [`Executor`] trait implemented identically by [`Client`],
//! [`Session`], and [`Tx`] (`CLIENT_CONTRACT.md` §9.2).

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use bytes::Bytes;
use futures_core::Stream;

use crate::batch::Batch;
use crate::client::Client;
use crate::error::{Error, Result};
use crate::format::Format;
use crate::options::{BatchOptions, InsertData, InsertOptions, RequestOptions};
use crate::rows::{ExecResult, ExportResult, InsertResult, QueryResult};
use crate::session::Session;
use crate::sql::quote_identifier;
use crate::transport::BoxFuture;
use crate::tsv::ByteStream;
use crate::tx::Tx;

/// Unified 5-operation SQL execution interface implemented identically by [`Client`],
/// [`Session`], and [`Tx`] (`CLIENT_CONTRACT.md` §9.2).
///
/// Write application and repository functions against `&impl Executor` or `&dyn Executor` so the
/// exact same code runs statelessly on a [`Client`], inside a stateful [`Session`], or inside an
/// interactive MVCC [`Tx`]:
///
/// - [`Executor::query`] / [`Executor::query_with`] → [`QueryResult`]
/// - [`Executor::exec`] / [`Executor::exec_with`] → [`ExecResult`]
/// - [`Executor::insert`] / [`Executor::insert_with`] → [`InsertResult`]
/// - [`Executor::batch`] → [`Batch`]
/// - [`Executor::export`] / [`Executor::export_with`] → [`ExportResult`]
///
/// # Examples
///
/// ```no_run
/// use coordinatordb::{Client, Executor, RequestOptions, Result, SessionOptions, TxOptions};
///
/// async fn find_user_name(db: &dyn Executor, id: u64) -> Result<Option<String>> {
///     let row = db
///         .query_with(
///             "SELECT name FROM users WHERE id = {id:UInt64}",
///             RequestOptions::default().with_param("id", id),
///         )
///         .await?
///         .first()
///         .await?;
///     row.map(|r| r.get_by_name::<String>("name")).transpose()
/// }
///
/// # async fn example(client: &Client) -> Result<()> {
/// let _ = find_user_name(client, 1).await?;
/// client
///     .session(SessionOptions::default(), |sess| async move {
///         find_user_name(&sess, 1).await
///     })
///     .await?;
/// client
///     .transaction(TxOptions::default(), |tx| async move {
///         find_user_name(&tx, 1).await
///     })
///     .await?;
/// # Ok(())
/// # }
/// ```
pub trait Executor: Send + Sync {
    /// Executes a result-producing SQL query and returns an O(1)-memory streaming [`QueryResult`].
    fn query<'a>(&'a self, sql: &'a str) -> BoxFuture<'a, Result<QueryResult>> {
        self.query_with(sql, RequestOptions::default())
    }

    /// Executes a result-producing SQL query with [`RequestOptions`] and returns a streaming [`QueryResult`].
    fn query_with<'a>(
        &'a self,
        sql: &'a str,
        opts: RequestOptions,
    ) -> BoxFuture<'a, Result<QueryResult>>;

    /// Executes a DDL/DML SQL statement and drains the HTTP body to surface mid-stream errors.
    fn exec<'a>(&'a self, sql: &'a str) -> BoxFuture<'a, Result<ExecResult>> {
        self.exec_with(sql, RequestOptions::default())
    }

    /// Executes a DDL/DML SQL statement with [`RequestOptions`].
    fn exec_with<'a>(
        &'a self,
        sql: &'a str,
        opts: RequestOptions,
    ) -> BoxFuture<'a, Result<ExecResult>>;

    /// Inserts structured rows or raw formatted bytes/streams into `table`
    /// (safely quoted via `quote_identifier`).
    fn insert<'a>(
        &'a self,
        table: &'a str,
        data: InsertData,
    ) -> BoxFuture<'a, Result<InsertResult>> {
        self.insert_with(table, data, InsertOptions::default())
    }

    /// Inserts structured rows or raw formatted bytes/streams into `table` with [`InsertOptions`].
    fn insert_with<'a>(
        &'a self,
        table: &'a str,
        data: InsertData,
        opts: InsertOptions,
    ) -> BoxFuture<'a, Result<InsertResult>>;

    /// Opens an O(1)-memory streaming [`Batch`] (`Format::SqlValues` default, or `Format::Tsv`),
    /// targeting either a table name (quoted via `quote_identifier`) or a full `INSERT INTO ...` statement.
    fn batch(&self, target: &str, opts: BatchOptions) -> Result<Batch>;

    /// Streams any of CoordinatorDB's 23 output [`Format`]s without buffering the full payload in memory.
    fn export<'a>(&'a self, sql: &'a str, format: Format) -> BoxFuture<'a, Result<ExportResult>> {
        self.export_with(sql, format, RequestOptions::default())
    }

    /// Streams any output [`Format`] with [`RequestOptions`].
    fn export_with<'a>(
        &'a self,
        sql: &'a str,
        format: Format,
        opts: RequestOptions,
    ) -> BoxFuture<'a, Result<ExportResult>>;
}

impl Executor for Client {
    fn query_with<'a>(
        &'a self,
        sql: &'a str,
        opts: RequestOptions,
    ) -> BoxFuture<'a, Result<QueryResult>> {
        Box::pin(Client::query_with(self, sql, opts))
    }

    fn exec_with<'a>(
        &'a self,
        sql: &'a str,
        opts: RequestOptions,
    ) -> BoxFuture<'a, Result<ExecResult>> {
        Box::pin(Client::exec_with(self, sql, opts))
    }

    fn insert_with<'a>(
        &'a self,
        table: &'a str,
        data: InsertData,
        opts: InsertOptions,
    ) -> BoxFuture<'a, Result<InsertResult>> {
        Box::pin(Client::insert_with(self, table, data, opts))
    }

    fn batch(&self, target: &str, opts: BatchOptions) -> Result<Batch> {
        Client::batch(self, target, opts)
    }

    fn export_with<'a>(
        &'a self,
        sql: &'a str,
        format: Format,
        opts: RequestOptions,
    ) -> BoxFuture<'a, Result<ExportResult>> {
        Box::pin(Client::export_with(self, sql, format, opts))
    }
}

impl Executor for Session {
    fn query_with<'a>(
        &'a self,
        sql: &'a str,
        opts: RequestOptions,
    ) -> BoxFuture<'a, Result<QueryResult>> {
        Box::pin(Session::query_with(self, sql, opts))
    }

    fn exec_with<'a>(
        &'a self,
        sql: &'a str,
        opts: RequestOptions,
    ) -> BoxFuture<'a, Result<ExecResult>> {
        Box::pin(Session::exec_with(self, sql, opts))
    }

    fn insert_with<'a>(
        &'a self,
        table: &'a str,
        data: InsertData,
        opts: InsertOptions,
    ) -> BoxFuture<'a, Result<InsertResult>> {
        Box::pin(Session::insert_with(self, table, data, opts))
    }

    fn batch(&self, target: &str, opts: BatchOptions) -> Result<Batch> {
        Session::batch(self, target, opts)
    }

    fn export_with<'a>(
        &'a self,
        sql: &'a str,
        format: Format,
        opts: RequestOptions,
    ) -> BoxFuture<'a, Result<ExportResult>> {
        Box::pin(Session::export_with(self, sql, format, opts))
    }
}

impl Executor for Tx {
    fn query_with<'a>(
        &'a self,
        sql: &'a str,
        opts: RequestOptions,
    ) -> BoxFuture<'a, Result<QueryResult>> {
        Box::pin(Tx::query_with(self, sql, opts))
    }

    fn exec_with<'a>(
        &'a self,
        sql: &'a str,
        opts: RequestOptions,
    ) -> BoxFuture<'a, Result<ExecResult>> {
        Box::pin(Tx::exec_with(self, sql, opts))
    }

    fn insert_with<'a>(
        &'a self,
        table: &'a str,
        data: InsertData,
        opts: InsertOptions,
    ) -> BoxFuture<'a, Result<InsertResult>> {
        Box::pin(Tx::insert_with(self, table, data, opts))
    }

    fn batch(&self, target: &str, opts: BatchOptions) -> Result<Batch> {
        Tx::batch(self, target, opts)
    }

    fn export_with<'a>(
        &'a self,
        sql: &'a str,
        format: Format,
        opts: RequestOptions,
    ) -> BoxFuture<'a, Result<ExportResult>> {
        Box::pin(Tx::export_with(self, sql, format, opts))
    }
}

impl<T: Executor + ?Sized> Executor for &T {
    fn query_with<'a>(
        &'a self,
        sql: &'a str,
        opts: RequestOptions,
    ) -> BoxFuture<'a, Result<QueryResult>> {
        (**self).query_with(sql, opts)
    }

    fn exec_with<'a>(
        &'a self,
        sql: &'a str,
        opts: RequestOptions,
    ) -> BoxFuture<'a, Result<ExecResult>> {
        (**self).exec_with(sql, opts)
    }

    fn insert_with<'a>(
        &'a self,
        table: &'a str,
        data: InsertData,
        opts: InsertOptions,
    ) -> BoxFuture<'a, Result<InsertResult>> {
        (**self).insert_with(table, data, opts)
    }

    fn batch(&self, target: &str, opts: BatchOptions) -> Result<Batch> {
        (**self).batch(target, opts)
    }

    fn export_with<'a>(
        &'a self,
        sql: &'a str,
        format: Format,
        opts: RequestOptions,
    ) -> BoxFuture<'a, Result<ExportResult>> {
        (**self).export_with(sql, format, opts)
    }
}

impl<T: Executor + ?Sized> Executor for Arc<T> {
    fn query_with<'a>(
        &'a self,
        sql: &'a str,
        opts: RequestOptions,
    ) -> BoxFuture<'a, Result<QueryResult>> {
        (**self).query_with(sql, opts)
    }

    fn exec_with<'a>(
        &'a self,
        sql: &'a str,
        opts: RequestOptions,
    ) -> BoxFuture<'a, Result<ExecResult>> {
        (**self).exec_with(sql, opts)
    }

    fn insert_with<'a>(
        &'a self,
        table: &'a str,
        data: InsertData,
        opts: InsertOptions,
    ) -> BoxFuture<'a, Result<InsertResult>> {
        (**self).insert_with(table, data, opts)
    }

    fn batch(&self, target: &str, opts: BatchOptions) -> Result<Batch> {
        (**self).batch(target, opts)
    }

    fn export_with<'a>(
        &'a self,
        sql: &'a str,
        format: Format,
        opts: RequestOptions,
    ) -> BoxFuture<'a, Result<ExportResult>> {
        (**self).export_with(sql, format, opts)
    }
}

/// Builds `INSERT INTO "table"` or `INSERT INTO "table" ("col1", "col2")` safely quoting all identifiers.
pub(crate) fn build_table_insert_sql(table: &str, columns: &[String]) -> Result<String> {
    let trimmed = table.trim();
    if trimmed.is_empty() {
        return Err(Error::InvalidConfig(
            "table name cannot be empty".to_string(),
        ));
    }
    let mut sql = format!("INSERT INTO {}", quote_identifier(trimmed));
    if !columns.is_empty() {
        sql.push_str(" (");
        for (i, col) in columns.iter().enumerate() {
            if i > 0 {
                sql.push_str(", ");
            }
            sql.push_str(&quote_identifier(col));
        }
        sql.push(')');
    }
    Ok(sql)
}

/// Wraps a single `Bytes` buffer as a [`ByteStream`].
pub(crate) fn bytes_to_byte_stream(bytes: Bytes) -> ByteStream {
    struct OnceBytesStream(Option<Bytes>);
    impl Stream for OnceBytesStream {
        type Item = Result<Bytes>;
        fn poll_next(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            Poll::Ready(self.0.take().map(Ok))
        }
    }
    Box::pin(OnceBytesStream(Some(bytes)))
}
