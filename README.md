<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/coordinatordb/coordinatordb/main/.github/assets/logo-dark.png">
    <source media="(prefers-color-scheme: light)" srcset="https://raw.githubusercontent.com/coordinatordb/coordinatordb/main/.github/assets/logo-light.png">
    <img alt="CoordinatorDB" src="https://raw.githubusercontent.com/coordinatordb/coordinatordb/main/.github/assets/logo-light.png" width="442">
  </picture>
</p>

<h3 align="center">
  Async Rust Client for CoordinatorDB
</h3>

<p align="center">
  <a href="https://github.com/coordinatordb/coordinatordb-rs/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/coordinatordb/coordinatordb-rs/ci.yml?style=flat-square&label=build" alt="Build Status"></a>
  <a href="https://coordinatordb.com/docs/clients/rust"><img src="https://img.shields.io/badge/docs-coordinatordb.com-0A66C2?style=flat-square" alt="Documentation"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Elastic%202.0-0A66C2?style=flat-square" alt="Elastic License 2.0"></a>
</p>

The official async Rust client (`coordinatordb`) for CoordinatorDB implementing **Client Contract v2.0** (Immutable Scoped Client & Short Methods). Built on `tokio`, `hyper` 1.x, and `rustls` (TLS 1.2+) with `#![forbid(unsafe_code)]` over CoordinatorDB's [HTTP SQL API](https://coordinatordb.com/docs/server/http-api).

## Features

- **Immutable Scoped Client (`with_*`)**: connect in one line via `Client::connect(dsn)` (or `Client::from_options` / `Client::with_transport`) and derive lightweight scoped clones (`with_database`, `with_read_only`, `with_timeout`, `with_headers`, `with_header`, `with_setting`, `with_settings`, `with_compression`, `with_query_id`, `with_hook`, `with_raw_strings`) sharing a single HTTP/1.1 connection pool with non-owning `close()`.
- **Engine-Native Query Features**: per-query CoordinatorDB `SETTINGS` (`&<name>=<val>`, including `async_insert` / `wait_for_async_insert`, validated against reserved query parameters and omitted on `session_close=1`), opt-in O(1) streaming gzip response decompression (`with_compression(true)`, optional `gzip` feature), and `X-CoordinatorDB-Query-Id` correlation IDs surfaced on `ResponseMeta` and lifecycle `Hooks`.
- **Direct Typed Hydration (`FromRow` & `serde`)**: zero-dependency `FromRow` trait (`all_from_row`, `one_from_row`, `first_from_row`) plus optional `serde` feature (enabled by default) providing `Row::deserialize<T>()`, `QueryResult::all_as<T>()` / `one_as<T>()` / `first_as<T>()`, and direct `query_as<T>` / `query_as_with<T>` on `Client`, `Session`, and `Tx`.
- **Safe Composable SQL Builder (`SqlBuilder` & `SqlFragment`)**: construct dynamic identifiers (`ident`, `qualified_ident`), SQL literals (`value`, `list`), precedence-preserving boolean trees (`and`, `or`), and optional `where_clause` fragments safely, and pass `&frag` directly to `query`, `query_as`, `exec`, and `export`.
- **Unified 5-Operation `Executor` Trait**: `Client`, `Session`, and `Tx` implement the exact same 5 operations directly — `query`, `exec`, `insert`, `batch`, and `export` (plus `*_with` overrides) — so repository code accepts `&impl Executor` or `&dyn Executor` transparently.
- **O(1)-Memory Streaming**: lazy `QueryResult` (`next_row`, `all`, `one`, `first`, `scalar<T>`, `column<T>`), chunked streaming `Batch` (`Format::SqlValues` default + `Format::Tsv`), row/byte/file `insert`, and streaming `export` (`into_stream`, `bytes`, `save_to`, `write_to`) across all 23 `Format` variants.
- **Stateful HTTP Sessions & MVCC Transactions**: scoped `db.session(...)` and `db.transaction(...)`, manual `db.open_session(...)` and `db.begin_transaction(...)`, scoped `tx.with_savepoint(...)` (plus `savepoint` / `rollback_to` / `release_savepoint`), `REPEATABLE READ` Snapshot Isolation, automatic conflict retries on `TRANSACTION_CONFLICT`, typed session helpers (`use_database`, `set`, `prepare`, `execute_prepared`, `deallocate`), and active stream guards (`Error::SessionBusy`).
- **Resilient Failover & `Retry-After`**: RFC 9110 `Retry-After` parsing (delta-seconds + IMF-fixdate HTTP-date) exposed on `ServerError::retry_after` and honored by `RetryTransport` (bounded by `max_delay` and caller timeout), plus health-aware multi-endpoint cooldown circuit breaker (`Options::failover_cooldown`, default `5s`) with half-open soonest-expiring recovery.
- **Typed Error Classification**: deterministic `ServerErrorKind` (`Authentication`, `Permission`, `TransactionConflict`, `ConstraintViolation`, `RateLimit`, `ClusterFailover`, `Sql`, `Coordinator`), ergonomic helpers (`is_authentication`, `is_permission`, `is_transaction_conflict`, `is_constraint_violation`, `is_rate_limit`, `is_cluster_failover`, `is_sql`), `Error::Connection { dial_failed, timed_out, .. }`, and all 147 canonical `ErrorCode` constants.
- **Observability & Extensibility**: lifecycle `Hooks` (`on_before_request`, `on_after_response`, `on_error`) with automatic `Authorization` redaction, `query_id` correlation, and panic isolation, plus pluggable `Transport` middleware via `Client::with_transport`.
- **Exact Type Handling**: fixed-point `Decimal`, `i128`/`u128`/`Value::BigInt` (`Int128`–`UInt256`), `u64`, `Uuid`, `CoordinatorDate`, signed `CoordinatorTime`, `CoordinatorDateTime`, composites (`Array`, `Map`, `Tuple`, `Nested`, `QBit`), `JSON`, `NaN`/`±Inf`, and lossless binary `Vec<u8>` via `with_raw_strings(true)`.

---

## Installation

```bash
cargo add --git https://github.com/coordinatordb/coordinatordb-rs
```

Or add to `Cargo.toml`:

```toml
[dependencies]
coordinatordb = { git = "https://github.com/coordinatordb/coordinatordb-rs" }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

### Cargo Features

| Feature | Default | Description |
| --- | --- | --- |
| `gzip` | Yes | O(1) streaming HTTP response decompression (`flate2`) when `with_compression(true)` / `Options::compression` is enabled. |
| `serde` | Yes | `Row::deserialize<T>()`, `QueryResult::all_as/one_as/first_as<T>()`, `Client`/`Session`/`Tx` `query_as<T>` & `query_as_with<T>`, plus `Serialize`/`Deserialize` for `Decimal`, `Uuid`, `CoordinatorDate`, `CoordinatorTime`, `CoordinatorDateTime`. |

Build with zero optional features (`default-features = false`) and still get full `FromRow` hydration and all core client functionality.

---

## Quick Start

```rust
use std::time::Duration;

use coordinatordb::{
    BatchOptions, Client, Decimal, Format, RequestOptions, SessionOptions, TxOptions, Value,
};

#[tokio::main]
async fn main() -> coordinatordb::Result<()> {
    let db = Client::connect("coordinatordb://analyst:secret@127.0.0.1:24702/app")?;

    let ping = db.ping().await?;
    println!("Connected to {} ({} in {:?})", ping.endpoint, ping.message, ping.latency);
    println!("CoordinatorDB {}", db.version().await?);

    // Immutable scoped clone sharing the same connection pool
    let analytics = db
        .with_database("analytics")
        .with_read_only(true)
        .with_timeout(Duration::from_secs(5));

    db.exec(
        "CREATE TABLE IF NOT EXISTS events (
            id UInt64,
            kind String,
            amount Decimal(12, 2)
        ) ORDER BY (kind, id)",
    )
    .await?;

    // Direct row insert
    db.insert(
        "events",
        vec![vec![
            Value::Uint(1),
            Value::from("buy"),
            Value::Decimal(Decimal::parse("19.99")?),
        ]],
    )
    .await?;

    // Stream 10,000 rows in O(1) memory
    let mut batch = db.batch("events", BatchOptions::default().with_columns(["id", "kind", "amount"]))?;
    for i in 2u64..=10_000 {
        batch
            .append(&[
                Value::Uint(i),
                Value::from("buy"),
                Value::Decimal(Decimal::parse("19.99")?),
            ])
            .await?;
    }
    let inserted = batch.send().await?;
    println!("Inserted {} rows in {} batches", inserted.rows_sent, inserted.batches);

    // Query with a scoped read-only clone (no RequestOptions needed for simple queries)
    let count: u64 = analytics
        .with_database("app")
        .query("SELECT count() FROM events")
        .await?
        .scalar()
        .await?;
    println!("Total events: {count}");

    // Parameterized query + lazy streaming iteration
    let mut rows = db
        .with_read_only(true)
        .query_with(
            "SELECT kind, count() AS n, sum(amount) AS total
             FROM events
             WHERE kind = {kind:String}
             GROUP BY kind",
            RequestOptions::default().with_param("kind", "buy"),
        )
        .await?;
    while let Some(row) = rows.next_row().await? {
        let kind: String = row.get_by_name("kind")?;
        let n: u64 = row.get_by_name("n")?;
        let total: Decimal = row.get_by_name("total")?;
        println!("{kind}: {n} rows, total={total}");
    }

    // Stream any of the 23 output formats directly to disk
    let bytes_written = db
        .with_read_only(true)
        .export("SELECT id, kind, amount FROM events ORDER BY id", Format::Parquet)
        .await?
        .save_to("events.parquet")
        .await?;
    println!("Exported {bytes_written} bytes to events.parquet");

    // Scoped MVCC transaction with savepoint and conflict retries
    db.transaction(TxOptions::default().with_max_retries(3), |tx| async move {
        tx.insert(
            "events",
            vec![vec![
                Value::Uint(10_001),
                Value::from("refund"),
                Value::Decimal(Decimal::parse("-19.99")?),
            ]],
        )
        .await?;

        tx.with_savepoint("sp1", |tx| async move {
            let n: u64 = tx.query("SELECT count() FROM events").await?.scalar().await?;
            println!("Rows visible inside tx: {n}");
            Ok(())
        })
        .await
    })
    .await?;

    // Scoped stateful session (always closes session_close=1 on exit)
    db.session(SessionOptions::default(), |sess| async move {
        sess.exec("CREATE TEMPORARY TABLE scratch (id UInt64)").await?;
        sess.prepare("get_id", "SELECT id FROM scratch WHERE id = $1").await?;
        let ids: Vec<u64> = sess
            .execute_prepared("get_id", &[Value::Uint(1)])
            .await?
            .column(0)
            .await?;
        sess.deallocate("get_id").await?;
        Ok(ids)
    })
    .await?;

    // Closing a scoped clone never tears down the root client's connection pool
    analytics.close().await?;
    db.close().await?;
    Ok(())
}
```

---

## Unified `Executor` Trait (`Client`, `Session`, `Tx`)

`Client`, `Session`, and `Tx` all implement the exact same 5-operation `Executor` trait (`query`, `exec`, `insert`, `batch`, `export`):

```rust
use coordinatordb::{Executor, RequestOptions, Result};

async fn find_user_name(db: &dyn Executor, id: u64) -> Result<Option<String>> {
    let row = db
        .query_with(
            "SELECT name FROM users WHERE id = {id:UInt64}",
            RequestOptions::default().with_param("id", id),
        )
        .await?
        .first()
        .await?;
    row.map(|r| r.get_by_name::<String>("name")).transpose()
}
```

Pass `&client`, `&session`, or `&tx` interchangeably with zero wrappers.

### Engine-Native Query Settings, Compression & Correlation IDs

```rust
use coordinatordb::{Client, InsertOptions, RequestOptions, Value};

let tuned = db
    .with_setting("max_workers", 4)
    .with_compression(true)
    .with_query_id("req-trace-42");

// Async inserts with server confirmation
tuned
    .insert_with(
        "events",
        vec![vec![Value::Uint(1), Value::from("buy")]],
        InsertOptions::default()
            .with_columns(["id", "kind"])
            .with_setting("async_insert", true)
            .with_setting("wait_for_async_insert", true),
    )
    .await?;

// Per-request settings & correlation ID override client-scoped defaults
let res = tuned
    .query_with(
        "SELECT count() FROM events",
        RequestOptions::default()
            .with_setting("max_workers", 8)
            .with_query_id("override-id"),
    )
    .await?;
assert_eq!(res.meta().query_id.as_deref(), Some("override-id"));
```

### Direct Typed Auto-Mapping (`query_as` & `FromRow`)

With the default `serde` feature enabled, deserialize rows directly into Rust structs on `Client`, `Session`, or `Tx`:

```rust
use coordinatordb::{Decimal, Result};
use serde::Deserialize;

#[derive(Debug, Deserialize)]
struct EventStats {
    kind: String,
    n: u64,
    total: Decimal,
}

let stats: Vec<EventStats> = db
    .with_read_only(true)
    .query_as("SELECT kind, count() AS n, sum(amount) AS total FROM events GROUP BY kind")
    .await?;
```

Or implement the zero-dependency `FromRow` trait (available even with `--no-default-features`) and collect via `all_from_row()`, `one_from_row()`, or `first_from_row()`.

### Safe Composable SQL Builder (`SqlBuilder` & `SqlFragment`)

Build queries with dynamic table/column identifiers, optional `WHERE` predicates, boolean `AND`/`OR` precedence groups, and `IN (...)` value lists without risking SQL injection. `SqlFragment` implements `Deref<Target = str>`, so `&frag` passes directly into `query`, `query_as`, `exec`, and `export`:

```rust
use coordinatordb::{SqlBuilder, SqlFragment};

let kind_in = SqlBuilder::new()
    .push_ident("kind")
    .push(" IN (")
    .push_list(["buy", "refund"])
    .push(")")
    .build()?;

let min_id = SqlBuilder::new()
    .push_ident("id")
    .push(" >= ")
    .push_value(100u64)
    .build()?;

let query = SqlBuilder::new()
    .push("SELECT ")
    .push_ident("id")
    .push(", ")
    .push_ident("amount")
    .push(" FROM ")
    .push_qualified_ident(["app", "events"])
    .push_where([kind_in, SqlFragment::empty(), min_id])
    .push(" ORDER BY ")
    .push_ident("id")
    .build()?;

let rows = db.query(&query).await?.all().await?;
```

### Lossless Binary Strings (`with_raw_strings`)

Use `with_raw_strings(true)` to decode `String` and `FixedString(N)` columns (including inside `Array`/`Map`/`Tuple`) as lossless raw `Vec<u8>` bytes without passing `RequestOptions`:

```rust
let raw = db.with_raw_strings(true);
let bytes: Vec<u8> = raw.query("SELECT payload FROM blobs WHERE id = 1").await?.scalar().await?;
```

### Streaming File Import & Export

```rust
use coordinatordb::{Format, InsertData, InsertOptions};

// Stream local Parquet file in O(1) memory
db.insert_with(
    "events",
    InsertData::from_file("events.parquet").await?,
    InsertOptions::default().with_format(Format::Parquet),
)
.await?;

// Stream query output to a file, writer, bytes, or ByteStream
db.export("SELECT * FROM events ORDER BY id", Format::Parquet)
    .await?
    .save_to("backup.parquet")
    .await?;
```

---

## API Overview

| Type | Methods |
| --- | --- |
| `Client` | `connect(dsn)`, `from_options(opts)`, `with_transport(opts, transport)`, `ping()`, `version()`, `close()`, `is_closed()`, `config()`, `transport()` |
| `Client` scoped clones | `with_database(db)`, `with_read_only(bool)`, `with_timeout(dur)`, `with_headers(iter)`, `with_header(k, v)`, `with_setting(k, v)`, `with_settings(iter)`, `with_compression(bool)`, `with_query_id(id)`, `with_hook(hooks)`, `with_raw_strings(bool)` |
| `Executor` (`Client`, `Session`, `Tx`) | `query` / `query_with`, `exec` / `exec_with`, `insert` / `insert_with`, `batch`, `export` / `export_with` (+ direct `query_as<T>` / `query_as_with<T>` with `serde`) |
| `Client` sessions & transactions | `session(opts, fn)`, `open_session(opts)`, `transaction(opts, fn)`, `begin_transaction(opts)` |
| `Session` | `Executor` + `query_as<T>`, `transaction(opts, fn)`, `begin_transaction(opts)`, `use_database(db)`, `set(k, v)`, `prepare(name, sql)`, `execute_prepared(name, args)`, `deallocate(name)`, `id()`, `in_transaction()`, `is_closed()`, `close()` |
| `Tx` | `Executor` + `query_as<T>`, `savepoint(name)`, `with_savepoint(name, fn)`, `rollback_to(name)`, `release_savepoint(name)`, `commit()`, `rollback()`, `session_id()`, `in_transaction()` |
| `QueryResult` | `next_row()`, `all()`, `one()`, `first()`, `scalar<T>()`, `column<T>(col)`, `all_from_row<T>()`, `one_from_row<T>()`, `first_from_row<T>()`, `all_as<T>()`, `one_as<T>()`, `first_as<T>()`, `columns()`, `column_types()`, `meta()`, `close()` |

---

## Lifecycle Observability Hooks

```rust
use coordinatordb::{Client, Hooks};

let db = Client::connect("coordinatordb://127.0.0.1:24702/default")?.with_hook(
    Hooks::new()
        .on_after_response(|ev| {
            println!("{} {} -> {} ({:?})", ev.method, ev.endpoint, ev.http_status, ev.duration);
        })
        .on_error(|ev| {
            eprintln!("{} {} failed: {}", ev.method, ev.endpoint, ev.error);
        }),
);
```

`Authorization` and `Proxy-Authorization` headers are automatically redacted before exposure to hooks, and hook panics are isolated so connection and session cleanup never breaks.

---

## Typed Error Handling

```rust
use coordinatordb::{ErrorCode, ServerErrorKind};

if let Err(err) = db.exec("SELECT * FROM missing_table").await {
    if err.is_authentication() {
        eprintln!("Invalid credentials");
    } else if err.is_permission() {
        eprintln!("Access denied / read-only");
    } else if err.is_transaction_conflict() {
        eprintln!("MVCC write conflict — retry transaction");
    } else if err.is_rate_limit() {
        eprintln!("Rate or resource limit exceeded");
    } else if err.is_code(ErrorCode::UNKNOWN_TABLE) {
        eprintln!("Table does not exist");
    }

    if let Some(srv) = err.as_server() {
        eprintln!("kind={} code={} http={}", srv.kind(), srv.code, srv.http_status);
        assert_eq!(srv.kind(), ServerErrorKind::Sql);
    }
}
```

---

## DSN and Connection Options

```text
coordinatordb://[user[:password]@]host1[:port1][,host2[:port2],...][/database][?key=value&...]
http://[user[:password]@]host1[:port1][,host2[:port2],...][/database][?key=value&...]
https://[user[:password]@]host1[:port1][,host2[:port2],...][/database][?key=value&...]
coordinatordb+http://...
coordinatordb+https://...
```

| Option | DSN Parameter | Default | Description |
| --- | --- | --- | --- |
| `addrs` | `host[:port][,host2[:port2]]` | `127.0.0.1:24702` | Single endpoint or comma-separated cluster failover endpoints. |
| `database` | `/database`, `database`, `db` | `default` | Target database. |
| `auth.username` | `user`, `username` | *(empty)* | HTTP Basic Auth username (`users.xml`). |
| `auth.password` | `password` | *(empty)* | HTTP Basic Auth password. |
| `tls.enabled` | `ssl`, `tls` | `false` (`true` for `https://`) | Enable HTTPS (defaults to port `443`). |
| `tls.ca_path` / `tls.ca_pem` | `ssl_ca`, `sslCa`, `tls_ca` | *(system roots)* | Custom PEM CA bundle. |
| `tls.cert_path` / `tls.key_path` | `ssl_cert`, `ssl_key` | *(none)* | Client certificate and private key PEM files for mTLS (or `cert_pem`/`key_pem`). |
| `tls.verify` | `ssl_verify=false` | `true` | Disable TLS certificate verification when `false` (development only). |
| `connect_timeout` | `connect_timeout` | `10s` | TCP dial and TLS handshake timeout (ms or duration such as `1.5s`). |
| `query_timeout` | `query_timeout`, `socket_timeout` | `None` *(unlimited)* | Default per-query end-to-end timeout (ms or duration such as `1m30s`). |
| `session_timeout_secs` | `session_timeout` | `60` (`60s`) | Idle timeout for stateful HTTP sessions (seconds or duration such as `2m`). |
| `read_only` | `read_only` | `false` | Send queries via HTTP `GET` (`403 READ_ONLY` on writes) and `BEGIN READ ONLY`. |
| `raw_strings` | — | `false` | Decode `String`/`FixedString` columns as lossless raw `Value::Bytes`. |
| `path_prefix` | `path_prefix` | *(empty)* | Reverse-proxy URL prefix (for example `/coordinatordb`). |
| `client_name` | `client_name` | `coordinatordb-rs/<version>` | `User-Agent` recorded in `system.client_connections`. |
| `headers` | `header.<name>` | *(none)* | Extra static HTTP headers sent on every request. |
| `settings` | — | *(empty)* | Client-scoped per-query CoordinatorDB `SETTINGS` (`&<name>=<val>`). |
| `compression` | — | `false` | Opt-in `Accept-Encoding: gzip` + O(1) streaming response decompression (`gzip` feature). |
| `query_id` | — | `None` | Default `X-CoordinatorDB-Query-Id` correlation header. |
| `failover_cooldown` | — | `5s` | Multi-endpoint health-aware cooldown duration (`Duration::ZERO` disables cooldown). |
| `retry` | — | *(disabled)* | Optional `RetryPolicy` for safe read-only `GET` queries and `ping()` (honors `Retry-After`). |
| `hooks` | — | *(empty)* | Lifecycle observability `Hooks` (`on_before_request`, `on_after_response`, `on_error`). |
| `Client::with_transport` | — | HTTP/1.1 + Rustls | Custom or wrapped `Transport` (wrap `HttpTransport::new(&opts)`). |

---

## Development and Testing

```bash
# Verify formatting and clippy lints (both all-features and no-default-features)
cargo fmt --all -- --check
cargo clippy --all-targets --all-features -- -D warnings
cargo clippy --all-targets --no-default-features -- -D warnings

# Run unit, contract conformance, and doc tests
cargo test --no-default-features --test unit --test conformance
cargo test --all-features --test unit --test conformance
cargo test --doc

# Run live integration tests against a specific coordinator-db binary
COORDINATORDB_BINARY=/path/to/coordinator-db cargo test --all-targets --all-features
```

---

## Links and License

- **Database Repository**: [github.com/coordinatordb/coordinatordb](https://github.com/coordinatordb/coordinatordb)
- **Documentation**: [coordinatordb.com/docs/clients/rust](https://coordinatordb.com/docs/clients/rust)
- **HTTP SQL API**: [coordinatordb.com/docs/server/http-api](https://coordinatordb.com/docs/server/http-api)
- **Contract Spec**: [`spec/CLIENT_CONTRACT.md`](spec/CLIENT_CONTRACT.md)
- **License**: [Elastic License 2.0 (ELv2)](LICENSE)
