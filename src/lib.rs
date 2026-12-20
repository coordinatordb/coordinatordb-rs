//! Official async Rust client for **CoordinatorDB**.
//!
//! Built strictly against the shared **CoordinatorDB Client Contract v1.0** (`spec/CLIENT_CONTRACT.md`):
//! - HTTP/1.1 keep-alive pooling with zero automatic redirects and explicit TLS 1.2+ (custom PEM CA & mTLS)
//! - O(1)-memory streaming reads (`Rows` over `tsv_with_column_names_and_types`, lossless binary `String`/`FixedString`)
//! - O(1)-memory streaming batch inserts (`Batch` over `FORMAT sql_values` / `FORMAT tsv`) and raw `export_stream`/`insert_stream` across all 22 formats
//! - Stateful HTTP sessions (`Session`) and interactive MVCC ACID transactions (`Tx`, savepoints, conflict retries)
//! - Multi-endpoint cluster failover with pre-connect vs post-connect write safety and TTL-bounded sticky session pinning
//! - All 145 structured engine [`ErrorCode`]s and 22 [`Format`]s verified against `spec/error_codes.json` and `spec/formats.json`
//! - Pluggable [`Transport`] trait for middleware (OpenTelemetry, logging, metrics, mocks)
//!
//! # Quick Start
//!
//! ```no_run
//! use coordinatordb::{BatchOptions, Client, Decimal, Format, PingResult, QueryOptions, TxOptions, Value};
//!
//! # async fn example() -> coordinatordb::Result<()> {
//! let client = Client::open_dsn("coordinatordb://127.0.0.1:24702/default")?;
//! let ping: PingResult = client.ping().await?;
//! assert!(ping.ok);
//! assert_eq!(ping.message, "Ok.");
//! assert!(ping.endpoint.contains("127.0.0.1:24702"));
//!
//! client.exec("CREATE TABLE IF NOT EXISTS events (id UInt64, amount Decimal(12, 2)) ORDER BY id").await?;
//!
//! let mut batch = client.prepare_batch("INSERT INTO events (id, amount)", BatchOptions::default())?;
//! batch.append(&[Value::Uint(1), Value::Decimal(Decimal::parse("19.99")?)]).await?;
//! batch.send().await?;
//!
//! let total: Decimal = client
//!     .query_scalar_with(
//!         "SELECT sum(amount) FROM events WHERE id >= {min_id:UInt64}",
//!         QueryOptions::default().with_param("min_id", 1u64).read_only(true),
//!     )
//!     .await?;
//! println!("total = {total}");
//! # Ok(())
//! # }
//! ```

pub mod batch;
pub mod client;
pub mod error;
pub mod format;
pub mod options;
pub mod rows;
pub mod session;
pub mod sql;
pub mod transport;
pub mod transport_http;
pub mod tsv;
pub mod tx;
pub mod types;
pub mod version;

pub use batch::Batch;
pub use client::Client;
pub use error::{parse_server_error, Error, ErrorCode, Result, ServerError};
pub use format::{Format, HeaderMode};
pub use options::{
    parse_dsn, Auth, BatchOptions, Endpoint, IsolationLevel, Options, QueryOptions, RetryPolicy,
    SessionOptions, TlsConfig, TxOptions,
};
pub use rows::{ExportStream, FromValue, Row, Rows};
pub use session::Session;
pub use transport::{
    BoxFuture, InsertRequest, PingResult, RetryTransport, SessionParams, Transport,
    TransportRequest, TransportResponse,
};
pub use transport_http::HttpTransport;
pub use tsv::ByteStream;
pub use tx::Tx;
pub use types::{
    ColumnType, CoordinatorDate, CoordinatorDateTime, CoordinatorTime, Decimal, TupleField, Uuid,
    Value,
};
pub use version::{DEFAULT_USER_AGENT, VERSION};
