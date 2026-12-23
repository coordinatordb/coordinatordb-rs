#![forbid(unsafe_code)]

//! Official async Rust client for **CoordinatorDB** (Client Contract v2.0 — Immutable Scoped Client & Short Methods).
//!
//! Built strictly against **CoordinatorDB Client Contract v2.0** (`spec/CLIENT_CONTRACT.md` §9):
//! - Single canonical entrypoints: [`Client::connect`] (DSN), [`Client::from_options`], and [`Client::with_transport`]
//! - Immutable scoped clones ([`Client::with_database`], [`Client::with_read_only`], [`Client::with_timeout`], [`Client::with_headers`], [`Client::with_header`], [`Client::with_setting`], [`Client::with_settings`], [`Client::with_compression`], [`Client::with_query_id`], [`Client::with_hook`], [`Client::with_raw_strings`]) sharing one HTTP connection pool with non-owning [`Client::close`]
//! - Safe composable dynamic SQL via [`SqlBuilder`] and [`SqlFragment`] (dereferencing directly to `&str` for [`Client::query`], [`Client::exec`], [`Client::export`], [`Session`], and [`Tx`])
//! - Unified 5-operation [`Executor`] trait implemented identically by [`Client`], [`Session`], and [`Tx`] (`query`/`query_with`, `exec`/`exec_with`, `insert`/`insert_with`, `batch`, `export`/`export_with`)
//! - Direct typed hydration via [`FromRow`] and (with the default `serde` feature) `Row::deserialize`, `QueryResult::all_as`, and `query_as` / `query_as_with`
//! - Rich result objects ([`QueryResult`], [`ExecResult`], [`InsertResult`], [`ExportResult`], [`PingResult`]) with [`ResponseMeta`]
//! - Deterministic typed server error classification ([`ServerErrorKind`]) and all 147 canonical [`ErrorCode`]s verified against `spec/error_codes.json` and `spec/conformance.json`
//! - HTTP/1.1 keep-alive pooling with zero automatic redirects and explicit TLS 1.2+ (custom PEM CA & mTLS)
//! - O(1)-memory streaming reads ([`QueryResult`] over `tsv_with_column_names_and_types`), streaming [`Batch`], and raw `insert` / `export` across all 23 [`Format`]s
//! - Scoped sessions ([`Client::session`]), MVCC transactions ([`Client::transaction`]), and savepoints ([`Tx::with_savepoint`])
//! - Pluggable lifecycle observability [`Hooks`] and low-level [`Transport`] middleware
//!
//! # Quick Start
//!
//! ```no_run
//! use std::time::Duration;
//!
//! use coordinatordb::{
//!     BatchOptions, Client, Decimal, Format, RequestOptions, SessionOptions, TxOptions, Value,
//! };
//!
//! # async fn example() -> coordinatordb::Result<()> {
//! let db = Client::connect("coordinatordb://127.0.0.1:24702/default")?;
//! let ping = db.ping().await?;
//! assert!(ping.ok);
//! assert_eq!(ping.message, "Ok.");
//!
//! let version = db.version().await?;
//! println!("CoordinatorDB {version}");
//!
//! db.exec("CREATE TABLE IF NOT EXISTS events (id UInt64, amount Decimal(12, 2)) ORDER BY id")
//!     .await?;
//!
//! let mut batch = db.batch("events", BatchOptions::default().with_columns(["id", "amount"]))?;
//! batch
//!     .append(&[Value::Uint(1), Value::Decimal(Decimal::parse("19.99")?)])
//!     .await?;
//! let res = batch.send().await?;
//! assert_eq!(res.rows_sent, 1);
//!
//! // Scoped read-only clone sharing the same connection pool
//! let analytics = db
//!     .with_database("default")
//!     .with_read_only(true)
//!     .with_timeout(Duration::from_secs(5));
//! let total: Decimal = analytics
//!     .query_with(
//!         "SELECT sum(amount) FROM events WHERE id >= {min_id:UInt64}",
//!         RequestOptions::default().with_param("min_id", 1u64),
//!     )
//!     .await?
//!     .scalar()
//!     .await?;
//! println!("total = {total}");
//!
//! let parquet = analytics
//!     .export("SELECT * FROM events ORDER BY id", Format::Parquet)
//!     .await?
//!     .bytes()
//!     .await?;
//! println!("exported {} bytes", parquet.len());
//!
//! // Scoped MVCC transaction with savepoint
//! db.transaction(TxOptions::default(), |tx| async move {
//!     tx.with_savepoint("sp1", |tx| async move {
//!         tx.insert(
//!             "events",
//!             vec![vec![Value::Uint(2), Value::Decimal(Decimal::parse("5.00")?)]],
//!         )
//!         .await?;
//!         Ok(())
//!     })
//!     .await
//! })
//! .await?;
//!
//! // Scoped stateful session (always closes via session_close=1)
//! db.session(SessionOptions::default(), |sess| async move {
//!     sess.exec("CREATE TEMPORARY TABLE scratch (id UInt64)")
//!         .await?;
//!     Ok(())
//! })
//! .await?;
//!
//! analytics.close().await?;
//! db.close().await?;
//! # Ok(())
//! # }
//! ```

pub mod batch;
pub mod client;
pub mod error;
pub mod executor;
pub mod format;
pub mod hooks;
pub mod options;
pub mod rows;
pub mod session;
pub mod sql;
pub mod sql_builder;
pub mod transport;
pub mod transport_http;
pub mod tsv;
pub mod tx;
pub mod types;
pub mod version;

pub use batch::Batch;
pub use client::Client;
pub use error::{
    parse_retry_after, parse_server_error, Error, ErrorCode, Result, ServerError, ServerErrorKind,
};
pub use executor::Executor;
pub use format::{Format, HeaderMode};
pub use hooks::{
    AfterResponseEvent, AfterResponseHook, BeforeRequestEvent, BeforeRequestHook, ErrorEvent,
    ErrorHook, Hooks,
};
pub use options::{
    parse_dsn, Auth, BatchOptions, Endpoint, InsertData, InsertOptions, IsolationLevel, Options,
    RequestOptions, RetryPolicy, SessionOptions, SettingValue, TlsConfig, TxOptions,
    DEFAULT_FAILOVER_COOLDOWN,
};
pub use rows::{
    ColumnRef, ExecResult, ExportResult, FromRow, FromValue, InsertResult, IntoColumnRef,
    QueryResult, Row,
};
pub use session::Session;
pub use sql_builder::{SqlBuilder, SqlFragment};
pub use transport::{
    BoxFuture, InsertRequest, PingResult, ResponseMeta, RetryTransport, SessionParams, Transport,
    TransportInsertResponse, TransportRequest, TransportResponse,
};
pub use transport_http::HttpTransport;
pub use tsv::ByteStream;
pub use tx::Tx;
pub use types::{
    ColumnType, CoordinatorDate, CoordinatorDateTime, CoordinatorTime, Decimal, TupleField, Uuid,
    Value,
};
pub use version::{DEFAULT_USER_AGENT, VERSION};
