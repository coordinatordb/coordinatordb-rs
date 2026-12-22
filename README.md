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

The async Rust client (`coordinatordb`) for CoordinatorDB. It is built on `tokio`, `hyper` 1.x, and `rustls` (TLS 1.2+) with `#![forbid(unsafe_code)]` and connects over CoordinatorDB's [HTTP SQL API](https://coordinatordb.com/docs/server/http-api).

## Features

- **HTTP/1.1 + Rustls transport**: persistent keep-alive pooling, redirects disabled, TLS 1.2+ with custom PEM CA bundles and mTLS, and end-to-end deadlines across headers and response bodies.
- **Typed API**: `Options`, `Auth`, `TlsConfig`, `RetryPolicy`, `QueryOptions`, `BatchOptions`, `SessionOptions`, `TxOptions`, all 22 `Format` variants, all 145 `ErrorCode` constants, and `Row::get<T>` / `Row::get_by_name<T>` via `FromValue`.
- **O(1)-memory streaming**: byte-accurate TSV row streaming (`Rows`), chunked streaming `Batch` (`Format::SqlValues` default + `Format::Tsv`) to avoid `TOO_MANY_PARTS` on `MergeColumns` tables, and `export_stream` / `export_bytes` / `insert_stream` across all 22 formats.
- **Stateful HTTP sessions and MVCC transactions**: `new_session`, `begin_tx`, and `tx` with `REPEATABLE READ` Snapshot Isolation, read-your-own-writes, savepoints, `BEGIN READ ONLY`, automatic `max_retries` on `TRANSACTION_CONFLICT`, `USE <db>`, temporary tables, `PREPARE`/`EXECUTE`, and active stream guards (`Error::SessionBusy`).
- **Exact type handling**: fixed-point `Decimal` (including `Decimal(38, 10)`), `i128`/`u128`/`Value::BigInt` (`Int128`–`UInt256`), `u64`, `Uuid`, `CoordinatorDate` (including negative years), signed `CoordinatorTime` (`-999:59:59`..`+999:59:59`), `CoordinatorDateTime`, `Array(T)`, `Map(K, V)`, `Tuple(...)`, `Nested(...)`, `QBit`, `JSON`, `NaN`/`±Inf`, and lossless binary `Vec<u8>` via `raw_strings(true)` / `get_raw_bytes`.
- **Cluster failover**: comma-separated DSN hosts (`coordinatordb://node1:24702,node2:24702/db`) or `Options.addrs` with pre-connect vs post-connect write safety and sticky session pinning.
- **Pluggable transport and shared contract**: wrap `HttpTransport` via `Client::with_transport` for tracing, metrics, retries (`RetryTransport`), or testing. The language-neutral specification lives in [`spec/CLIENT_CONTRACT.md`](spec/CLIENT_CONTRACT.md).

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

---

## Quick Start

```rust
use std::time::Duration;

use coordinatordb::{Auth, BatchOptions, Client, Decimal, Options, QueryOptions, Value};

#[tokio::main]
async fn main() -> coordinatordb::Result<()> {
    let mut opts = Options::new("127.0.0.1:24702");
    opts.database = "default".to_string();
    opts.auth = Auth::new("analyst", "secret");
    opts.connect_timeout = Duration::from_secs(5);
    opts.query_timeout = Some(Duration::from_secs(30));

    let client = Client::open(opts)?;
    let ping = client.ping().await?;
    println!("Connected to {} ({} in {:?})", ping.endpoint, ping.message, ping.latency);

    client
        .exec(
            "CREATE TABLE IF NOT EXISTS events (
                id UInt64,
                kind String,
                amount Decimal(12, 2)
            ) ORDER BY (kind, id)",
        )
        .await?;

    // Stream 10,000 rows in O(1) memory
    let mut batch = client.prepare_batch(
        "INSERT INTO events (id, kind, amount)",
        BatchOptions {
            batch_size: 5_000,
            ..BatchOptions::default()
        },
    )?;
    for i in 1u64..=10_000 {
        batch
            .append(&[
                Value::Uint(i),
                Value::from("purchase"),
                Value::Decimal(Decimal::parse("19.99")?),
            ])
            .await?;
    }
    batch.send().await?;

    // Query with HTTP bind parameters and read-only enforcement
    let mut rows = client
        .query_with(
            "SELECT kind, count() AS rows, sum(amount) AS total
             FROM events
             WHERE amount >= {min:Decimal(12, 2)}
             GROUP BY kind
             ORDER BY kind",
            QueryOptions::default()
                .with_param("min", Decimal::parse("10.00")?)
                .read_only(true),
        )
        .await?;

    while let Some(row) = rows.next_row().await? {
        let kind: String = row.get_by_name("kind")?;
        let count: u64 = row.get_by_name("rows")?;
        let total: Decimal = row.get_by_name("total")?;
        println!("{kind}: {count} rows, total={total}");
    }

    client.close().await?;
    Ok(())
}
```

---

## Export and Import

```rust
use coordinatordb::{Format, QueryOptions};

// Export as an O(1)-memory byte stream or Vec<u8>
let mut stream = client
    .export_stream(
        "SELECT * FROM events ORDER BY id",
        Format::Parquet,
        QueryOptions::default().read_only(true),
    )
    .await?;
while let Some(chunk) = stream.next_chunk().await? {
    let _ = chunk;
}

let parquet_bytes = client
    .export_bytes(
        "SELECT * FROM events ORDER BY id",
        Format::Parquet,
        QueryOptions::default().read_only(true),
    )
    .await?;

// Stream a ByteStream directly into a table
client
    .insert_stream(
        "INSERT INTO events",
        Format::JsonLines,
        jsonl_byte_stream,
        QueryOptions::default(),
    )
    .await?;
```

## Sessions and Transactions

```rust
use coordinatordb::{Decimal, QueryOptions, SessionOptions, TxOptions, Value};

// Interactive MVCC transaction with savepoints and conflict retries
client
    .tx(
        TxOptions {
            max_retries: 3,
            ..TxOptions::default()
        },
        |tx| async move {
            tx.exec_with(
                "INSERT INTO events VALUES (?, ?, ?)",
                QueryOptions::default().with_args([
                    Value::Uint(1),
                    Value::from("purchase"),
                    Value::Decimal(Decimal::parse("49.50")?),
                ]),
            )
            .await?;
            let cnt: u64 = tx.query_scalar("SELECT count() FROM events").await?;
            tx.savepoint("sp1").await?;
            tx.exec_with(
                "INSERT INTO audit_log VALUES (?, ?)",
                QueryOptions::default().with_args([Value::Uint(cnt), Value::from("created")]),
            )
            .await?;
            tx.release_savepoint("sp1").await
        },
    )
    .await?;

// Stateful session for USE <db>, TEMP TABLE, SET, and PREPARE / EXECUTE
let sess = client.new_session(SessionOptions {
    timeout_secs: Some(60),
    ..SessionOptions::default()
})?;
sess.exec("USE analytics").await?;
sess.exec("CREATE TEMPORARY TABLE scratch (id UInt64)").await?;
sess.close().await?;
```

## Error Handling

```rust
use coordinatordb::ErrorCode;

if let Err(err) = client.exec("SELECT * FROM missing_table").await {
    if err.is_code(ErrorCode::TOO_MANY_PARTS) {
        // Match numeric error codes directly
    }
    if let Some(srv) = err.as_server() {
        if srv.is_retryable() {
            eprintln!("retryable error [{} {}]: {}", srv.code.code(), srv.name, srv.message);
        }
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
| `path_prefix` | `path_prefix` | *(empty)* | Reverse-proxy URL prefix (for example `/coordinatordb`). |
| `client_name` | `client_name` | `coordinatordb-rs/<version>` | `User-Agent` recorded in `system.client_connections`. |
| `headers` | `header.<name>` | *(none)* | Extra static HTTP headers sent on every request. |
| `retry` | — | *(disabled)* | Optional `RetryPolicy` for safe read-only `GET` queries and `ping()`. |
| `Client::with_transport` | — | HTTP/1.1 + Rustls | Custom or wrapped `Transport` (wrap `HttpTransport::new(&opts)`). |

---

## Type Mapping

| CoordinatorDB Type | Rust Type |
| --- | --- |
| `Bool` | `bool` |
| `Int8`, `Int16`, `Int32`, `Int64` | `i32` / `i64` (`Value::Int`) |
| `UInt8`, `UInt16`, `UInt32`, `UInt64` | `u64` (`Value::Uint`) |
| `Int128`, `UInt128` | `i128` / `u128` (`Value::Int128` / `Value::Uint128`) |
| `Int256`, `UInt256` | `Value::BigInt(String)` |
| `Float16`, `BFloat16`, `Float32`, `Float64` | `f32` / `f64` (preserves `NaN`, `±Inf`) |
| `Decimal(P, S)` | `Decimal` |
| `String`, `FixedString(N)` | `String` or `Vec<u8>` (lossless binary bytes) |
| `Nullable(T)` | `Option<T>` |
| `Date`, `Date32` | `CoordinatorDate` |
| `Time`, `Time64(S)` | `CoordinatorTime` (`-999:59:59`..`+999:59:59`) |
| `DateTime`, `DateTime64(P[, tz])` | `CoordinatorDateTime` |
| `UUID` | `Uuid` or `String` |
| `IPv4`, `IPv6`, `Enum8`, `Enum16` | `String` |
| `Array(T)`, `QBit(E, D)` | `Value::Array(Vec<Value>)` |
| `Map(K, V)` | `Value::Map(Vec<(Value, Value)>)` |
| `Tuple(...)`, `Nested(...)` | `Value::Tuple(Vec<Value>)` / `Value::Array(...)` |
| `JSON` | `Value::Json(String)` |

---

## Development and Testing

```bash
# Verify formatting and clippy lints
cargo fmt --all -- --check
cargo clippy --all-targets -- -D warnings

# Run unit, contract conformance, and doc tests
cargo test --test conformance --test unit
cargo test --doc

# Run live integration tests against a specific coordinator-db binary
COORDINATORDB_BINARY=/path/to/coordinator-db cargo test --all-targets
```

---

## Links and License

- **Database Repository**: [github.com/coordinatordb/coordinatordb](https://github.com/coordinatordb/coordinatordb)
- **Documentation**: [coordinatordb.com/docs/clients/rust](https://coordinatordb.com/docs/clients/rust)
- **HTTP SQL API**: [coordinatordb.com/docs/server/http-api](https://coordinatordb.com/docs/server/http-api)
- **Go Client**: [github.com/coordinatordb/coordinatordb-go](https://github.com/coordinatordb/coordinatordb-go)
- **JavaScript / TypeScript Client**: [github.com/coordinatordb/coordinatordb-js](https://github.com/coordinatordb/coordinatordb-js)
- **JDBC Driver**: [github.com/coordinatordb/coordinatordb-jdbc](https://github.com/coordinatordb/coordinatordb-jdbc)
- **Helm Charts**: [github.com/coordinatordb/coordinatordb-helm](https://github.com/coordinatordb/coordinatordb-helm)
- **Homebrew Tap**: [github.com/coordinatordb/homebrew-tap](https://github.com/coordinatordb/homebrew-tap)
- **Agent Skills**: [github.com/coordinatordb/agent-skills](https://github.com/coordinatordb/agent-skills)
- **License**: [Elastic License 2.0 (ELv2)](LICENSE)
