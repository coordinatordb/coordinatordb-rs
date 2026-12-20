# CoordinatorDB Client Contract (v1.0)

Language-neutral specification for official and third-party **CoordinatorDB HTTP clients** (Go, Java/JDBC, TypeScript/JS, Python, Rust, PHP, C#, etc.), verified directly against the CoordinatorDB Rust engine (`database/`).

Machine-readable registries & conformance test vectors live alongside this document:
- [`error_codes.json`](error_codes.json) — all 145 stable engine error codes, categories, HTTP status codes, and retryability flags.
- [`formats.json`](formats.json) — all 22 built-in data formats with input/output capabilities, header modes, random-access/external-schema flags, and MIME `Content-Type`s.
- [`conformance.json`](conformance.json) — golden test vectors for DSN parsing, error parsing, `ColumnType` parsing, TSV escaping, SQL lexing, `quoteIdentifier`, `prepareForFormat`, SQL literal encoding, and HTTP `param_*` encoding.
- [`generate.py`](generate.py) — zero-dependency script to regenerate, verify (`--check`) against `database/`, and sync/verify (`--sync-sdks` / `--check-sync`) across sibling SDK repositories.

---

## 1. Wire Transport & HTTP Protocol

Clients target CoordinatorDB's HTTP/1.1 SQL API (`http://127.0.0.1:24702` by default).

### 1.1 Endpoints

| Operation | HTTP Method & Path | Body | Auth |
| --- | --- | --- | --- |
| Unauthenticated health check | `GET {pathPrefix}/ping` | empty | Never |
| Authenticated liveness check | `GET {pathPrefix}/` (no `query`) | empty | Required when `users.xml` is enabled |
| Browser CORS preflight | `OPTIONS {pathPrefix}/` | empty | Never (`204 No Content`) |
| Read-only query | `GET {pathPrefix}/?database=...&query=...&param_*=...` | empty | Required |
| General SQL statement | `POST {pathPrefix}/?database=...&param_*=...` | UTF-8 SQL | Required |
| Streaming formatted INSERT | `POST {pathPrefix}/?database=...&query=INSERT+INTO+...+FORMAT+<fmt>` | Streamed rows | Required |
| Close stateful HTTP session | `POST {pathPrefix}/?session_id=<id>&session_close=1` | empty | Required |

Non-empty request bodies on `GET /` or `session_close=1` are rejected by the server with `400 INVALID_ARGUMENT`.

### 1.2 Accepted URL Query Parameters

CoordinatorDB rejects unknown or repeated query parameters with `400 INVALID_ARGUMENT`. Clients MUST emit only:
- `database`: target database name (defaults to `default`; omit on subsequent `session_check=1` requests so server-side `USE <db>` persists).
- `query`: URL-encoded SQL (required for `GET` queries and streaming `POST` formatted inserts).
- `param_<name>`: named SQL bind parameter passed as an untyped `Value::String` into `QueryParams::named`. Keys MUST be non-empty.
  - **Typed named parameters (`{name:Type}`)** parse the string via `read_text_checked` into `Type`; for `Nullable(T)` targets, the exact 2-byte value `\N` converts to SQL `NULL`. (Consequently, `{x:Nullable(String)}` cannot receive the literal two-character string `"\N"` via HTTP `param_*` — use SQL literals or `FORMAT sql_values` instead.)
  - **Untyped named parameters (`:name`, `@name`)** ALWAYS remain `DataType::String` over HTTP without type coercion and without converting `\N` to `NULL` (`param_x=\N` binds the literal 2-character string `"\N"`).
  - **Positional parameters (`?`, `$1..$N`)** are NOT bound via HTTP `param_*`; clients offering `?` binding substitute safe SQL literals client-side (or use `PREPARE`/`EXECUTE` inside a stateful session).
- `session_id`: 1–128 ASCII characters from `[A-Za-z0-9._-]` (UUIDv4 recommended). `session_id` lives in a **server-wide global namespace** owned by the creating Basic Auth user (access by another user returns `403 ACCESS_DENIED`). Passing `session_id` on `GET /` without `query` returns `400 INVALID_ARGUMENT`.
- `session_timeout`: positive integer seconds (requires `session_id`; server default `60`, server default max `3600`, max simultaneous sessions `1024` returning `503 TOO_MANY_CONNECTIONS`).
- `session_check`: `1` or `0` (requires `session_id`). Set `0` (or omit) on the first request that creates the session, and `1` on all subsequent requests so expired sessions fail with `400 INVALID_TRANSACTION_STATE` instead of silently starting a fresh session.
- `session_close`: `1` (or `0`) on `POST` with empty body (requires `session_id`; `session_close=1` cannot be combined with `query`, `session_timeout`, `session_check`, or `param_*`).

### 1.3 Headers, Streaming, CORS & HTTP Client Requirements

- **User-Agent**: always set `User-Agent: coordinatordb-<lang>/<version>` (or configured `client_name`) — recorded in `system.client_connections`.
- **Auth**: HTTP Basic Auth (`Authorization: Basic <base64(user:password)>`). Credentials MUST NEVER be sent in URL query parameters. CoordinatorDB rejects requests with multiple `Authorization` headers with `401 AUTHENTICATION_FAILED`, so clients MUST deduplicate headers case-insensitively.
- **Custom Headers**: clients SHOULD support extra static headers on client options and per-request/per-session headers (including forwarding session headers on `session_close=1` for reverse proxies, Cloudflare Access, API gateways, `traceparent`).
- **Redirects**: clients MUST disable automatic HTTP redirects (`Redirect.NEVER` / `http.ErrUseLastResponse` / `redirect: "manual"`, explicitly rejecting browser `opaqueredirect` responses) to prevent `POST`→`GET` conversion, streaming body breakage, or credential/query leakage.
- **Mid-stream `HTTP 200` errors (>64 KiB)**: CoordinatorDB buffers only the first 64 KiB (`HTTP_CHUNK_BYTES`) before sending `HTTP 200 OK`. If execution fails later, the server terminates the chunked HTTP body abruptly **without an error trailer** and without finalizing binary footers (Parquet/Arrow/XLSX). Clients MUST propagate body-read / `UnexpectedEOF` errors in BOTH `Query` and `Exec` (never discarding `io.Copy` errors!).
- **Keep-Alive**: clients MUST reuse persistent HTTP/1.1 connections and cleanly drain small unread responses (e.g., <=512 B on single-row queries) before closing the stream so connections return to the pool; large abandoned streams should close immediately to trigger server-side query cancellation (`RequestResources::drop`).
- **TLS / mTLS**: minimum TLS 1.2 explicitly enforced; support custom PEM CA bundles (`ssl_ca`), optional mTLS client cert+key (`ssl_cert`, `ssl_key`), and dev-only certificate verification opt-out (`ssl_verify=false`).
- **CORS (Browser clients)**: CoordinatorDB emits `Access-Control-Allow-Origin: *`, `Access-Control-Allow-Methods: GET, POST, OPTIONS`, `Access-Control-Allow-Headers: Authorization, Content-Type`, and `Access-Control-Expose-Headers: X-CoordinatorDB-In-Transaction` **ONLY on `/`**, NOT on `/ping` or `/play*`. Browser transports SHOULD use `GET {baseURL}/` for `ping()`.
- **Extensible Transport**: expose a pluggable low-level `Transport` interface AND a constructor/wrapper for the built-in HTTP transport so callers can add OpenTelemetry tracing, metrics, logging, retries, or mocks without reimplementing HTTP.

### 1.4 Health Check (`PingResult`)

CoordinatorDB returns `HTTP 200 OK` with body `"Ok.\n"` on `GET {pathPrefix}/ping` (unauthenticated) and `GET {pathPrefix}/` (authenticated / browser CORS).

- On success, client `ping` / `Ping` MUST read and trim the `200 OK` response body (defaulting to `"Ok."` if the body is empty), measure the round-trip latency of the successful attempt, and record the responding endpoint base URL (for example `"http://127.0.0.1:24702"` or `"https://node2:443/prefix"`).
- Client `ping` / `Ping` returns a structured `PingResult` with:
  - `ok` (`OK`): boolean (`true` on success)
  - `message` (`Message`): trimmed response text (e.g. `"Ok."`)
  - `latency` / `latencyMs` (`Latency`): elapsed round-trip time of the successful attempt
  - `endpoint` (`Endpoint`): responding endpoint base URL (identifies the surviving node after multi-endpoint cluster failover)
- Standard database driver interfaces MUST keep their standard signatures for 100% backwards compatibility:
  - Go `database/sql/driver.Pinger`: `Ping(ctx context.Context) error` (discards `PingResult`, returns `err`).
  - JDBC `java.sql.Connection`: `isValid(int timeout)` returns `boolean` (`true` on success, `false` on failure without throwing `SQLException` when the server is unreachable).

---

## 2. Canonical DSN & Options Specification

Standard URL form (single-node or multi-node cluster failover):

```text
coordinatordb://[user[:password]@]host1[:port1][,host2[:port2],...][/database][?key=value&...]
http://[user[:password]@]host1[:port1][,host2[:port2],...][/database][?key=value&...]
https://[user[:password]@]host1[:port1][,host2[:port2],...][/database][?key=value&...]
coordinatordb+http://...
coordinatordb+https://...
```

Language-specific wrappers (such as JDBC's `jdbc:coordinatordb://...`, `jdbc:coordinatordb:http://...`, `jdbc:coordinatordb:https://...`) strip their prefix and follow the exact same rules.

### 2.0 Multi-Endpoint Cluster Failover Rules

When multiple endpoints are configured (`Addrs` or comma-separated DSN hosts):
- Clients maintain a sticky active endpoint index and fail over to the next node on connection failures or cluster failover errors (`NOT_METASTORE_LEADER` `5010`, `NO_METASTORE_QUORUM` `5009`, `SHARD_FAILOVER_IN_PROGRESS` `5011`; plus `503`/`502` on read-only queries and `Ping`).
- Mutating writes MUST ONLY fail over when TCP/TLS dial failed **before sending request bytes** (never on post-connect socket resets/EOF!), or when the server explicitly rejected the write before applying it (`5009`/`5010`/`5011`).
- **Stateful HTTP sessions MUST stay pinned** to the endpoint that created `session_id` (including `session_close=1`), refreshing the pin TTL on every active session request and bounding/evicting stale entries so leaked sessions cannot leak memory. Never pin an unestablished session before receiving a server response (or `X-CoordinatorDB-In-Transaction` error).

### 2.1 Defaults & Precedence

- Default host: `127.0.0.1`
- Default port: `24702` for HTTP, `443` for HTTPS (when `ssl=true` or `https://` / `coordinatordb+https://`)
- Default database: `default`
- Default connect timeout: `10000 ms` (`10s`)
- Default query/socket timeout: `0` (unlimited beyond caller deadline/context); `Ping` defaults to `connectTimeout` when `queryTimeout == 0`.
- Default session timeout: `60 s`
- Explicit query parameters override URL userinfo and path segments (`?database=foo` overrides `/bar`). Unknown query parameters MUST be rejected with invalid config. Parameter names are matched case-insensitively; canonical `snake_case` keys deterministically take precedence if both canonical and alias appear.
- Database path in URL MUST be a single segment (`/analytics`). Multi-segment paths MUST be rejected as invalid config (use `path_prefix` for reverse proxies).
- Boolean values accept (case-insensitively): `1`, `true`, `yes`, `on` → `true`; `0`, `false`, `no`, `off` → `false`.
- Duration values accept integer ms (or seconds for `session_timeout`) OR human duration strings with `ms`, `s`, `m`, `h` including fractional/compound forms (`500ms`, `1.5s`, `1m30s`, `2m`, `1h`).

### 2.2 Canonical Parameter Names & Aliases

| Canonical (`snake_case`) | Accepted Aliases | Type / Units | Default | Notes |
| --- | --- | --- | --- | --- |
| `user` | `username` | string | `""` | Basic Auth username |
| `password` | — | string | `""` | Basic Auth password |
| `database` | `db` | string | `default` | Target database |
| `ssl` | `tls` | bool | `false` (`true` for `https://`) | Enable HTTPS; `https://` + `ssl=false` MUST fail |
| `ssl_ca` | `sslCa`, `tls_ca` | path | `""` | PEM CA bundle (implies `ssl=true`; explicit `ssl=false` + `ssl_ca` MUST fail) |
| `ssl_cert` | `sslCert`, `tls_cert` | path | `""` | Optional mTLS client cert PEM (implies `ssl=true`; requires `ssl_key`) |
| `ssl_key` | `sslKey`, `tls_key` | path | `""` | Optional mTLS client private key PEM (implies `ssl=true`; requires `ssl_cert`) |
| `ssl_verify` | `sslVerify` | bool | `true` | Verify server cert; `ssl_verify=false` alone MUST NOT enable HTTPS when `ssl=false` |
| `connect_timeout` | `connectTimeout` | int ms or duration (`5s`, `500ms`) | `10000` (`10s`) | Dial + TLS handshake timeout |
| `query_timeout` | `queryTimeout`, `socket_timeout`, `socketTimeout` | int ms or duration | `0` | Per-request read/exec timeout |
| `session_timeout` | `sessionTimeout` | int seconds or duration (`60s`, `2m`) | `60` (`60s`) | Server-side idle session timeout (positive integer seconds) |
| `read_only` | `readOnly` | bool | `false` | Send queries via HTTP `GET` (and `BEGIN READ ONLY` in tx) |
| `path_prefix` | `pathPrefix` | URL path | `""` | Reverse-proxy mount prefix (normalized to `/prefix`, no trailing `/`) |
| `client_name` | `clientName` | string | `coordinatordb-<lang>/<ver>` | `User-Agent` header |

---

## 3. Stateful HTTP Sessions & ACID Transactions

Clients MUST support CoordinatorDB's stateful HTTP sessions (`session_id`) for interactive transactions and session-scoped state (`USE`, `SET`, `CREATE TEMPORARY TABLE`, `PREPARE`/`EXECUTE`/`DEALLOCATE`):

1. **Session creation**: generate a fresh random `session_id` (UUIDv4, valid `[A-Za-z0-9._-]`).
2. **First request**: pass `database`, `session_id`, `session_timeout`, and omit `session_check` (or `session_check=0`).
3. **Subsequent requests**: pass `session_id`, `session_timeout`, and `session_check=1`; omit `database` so `USE <db>` inside the session persists.
4. **Transaction state tracking (`X-CoordinatorDB-In-Transaction`)**:
   - Read `X-CoordinatorDB-In-Transaction` (`1` / `0`) on EVERY session response (including HTTP error responses!).
   - Note server timing: on responses `<= 64 KiB` and early errors, the header reflects state **after** statement execution; on streaming responses `> 64 KiB`, it is captured **before** streaming starts (`OutputEvent::Started`). It is omitted on stateless requests, `session_close=1`, and session activation failures.
5. **Interactive transactions**:
   - Start with `BEGIN` (or `BEGIN READ ONLY` when read-only).
   - Allow both writes (`Exec`, `PrepareBatch`, `InsertStream`) AND reads (`Query`, `QueryRow`, `ExportStream`) inside the same transaction with full MVCC Snapshot Isolation (`REPEATABLE READ`) and read-your-own-writes.
   - Support `SAVEPOINT <ident>`, `ROLLBACK TO SAVEPOINT <ident>`, `RELEASE SAVEPOINT <ident>`. Reject empty/whitespace savepoint names explicitly.
   - Reject unsupported isolation levels (`SERIALIZABLE`, `READ COMMITTED`, `READ UNCOMMITTED`) explicitly instead of silently downgrading (only `DEFAULT`, `REPEATABLE READ`, and `SNAPSHOT` are supported).
   - On `Commit()` failure: do **NOT** mark the transaction closed before `COMMIT` succeeds on a borrowed session (`!ownsSession`) so subsequent `Rollback()` still rolls back an open/aborted transaction cleanly.
   - On `Commit()` / `Rollback()` / callback error / panic: execute `COMMIT` or `ROLLBACK` and close owned sessions via `POST /?session_id=<id>&session_close=1` (best-effort) so server resources release immediately.
6. **Exclusivity, active streaming guard & close ordering**:
   - CoordinatorDB rejects any concurrent request (including `session_close=1`!) on a busy session with `400 INVALID_TRANSACTION_STATE`.
   - Clients MUST serialize operations on the same `Session`/`Tx`, reject new statements while a previous streaming cursor is still open (`ErrSessionBusy` / `SESSION_BUSY`), and **close any active streaming cursor before sending `session_close=1`** inside `Session.Close()`.
7. **Transaction conflict retries**: Automatic statement-level retries MUST NOT run inside a transaction; instead, clients SHOULD offer an opt-in callback-level retry option (e.g. `WithTxRetries(n)` / `maxRetries`) that re-runs the entire transaction callback from `BEGIN` with exponential backoff + jitter when CoordinatorDB returns `TRANSACTION_CONFLICT` (`1110`, HTTP `409`).

---

## 4. Tabular Streaming Format (`tsv_with_column_names_and_types`)

### 4.1 Result Format Detection & Header Validation

- For result-producing queries (`SELECT`, `WITH ... SELECT`, `SHOW`, `DESCRIBE`, `DESC`, `EXPLAIN`, `EXISTS`, `VALUES`, `TABLE`, top-level `RETURNING` on `INSERT`/`REPLACE`/`UPDATE`/`DELETE`/`MERGE`, `EXECUTE`, `CALL`) without an explicit trailing `FORMAT <fmt>`, clients strip trailing semicolons/comments and append `\nFORMAT tsv_with_column_names_and_types`.
- **Do NOT confuse base `tsv` with `tsv_with_column_names_and_types`**: base `tsv` (the HTTP default when `FORMAT` is omitted, and forced by the server on stateless multi-statement `BEGIN;...;COMMIT;`) outputs `NULL` as `"NULL"`, escapes control chars via Rust `char::escape_default()` (`\u{0}`), encodes non-UTF-8 as `\xFF`, and double-escapes `\\'` inside composites — it does NOT round-trip with TSV input.
- Responses with `Content-Type` containing `header=present` contain:
  - Line 1: tab-separated escaped column names.
  - Line 2: tab-separated escaped SQL column types.
  - Lines 3..N: tab-separated data rows (separated strictly by `0x0A` `\n`, stripping optional trailing `0x0D` `\r`; never splitting on bare `\r` inside a field!).
- Clients MUST verify `header=present` when parsing `tsv_with_column_names_and_types` and reject headerless TSV responses instead of silently treating row 1 as column names.

### 4.2 Exact TSV Escaping Rules

Mirrors `coordinator-output/src/tsv.rs`:
- Field separator: `\t` (`0x09`). Row separator: `\n` (`0x0A`; strip optional trailing `\r` `0x0D`).
- SQL `NULL` cell: exact 2 bytes `\N`. Literal string `\N` is transmitted as `\\N`.
- Escape sequences: `\0` (NUL), `\b` (BS), `\t` (TAB), `\n` (LF), `\f` (FF), `\r` (CR), `\\` (backslash).
- Single quote `\'` is escaped ONLY in header lines and columns whose unwrapped base type (unwrapping `Nullable(...)`, `LowCardinality(...)`, `SimpleAggregateFunction([ver,] fn, T)`) is `String` or `FixedString(N)`.
- For composite columns (`Array(...)`, `Map(...)`, `Tuple(...)`, `Nested(...)`, `QBit(...)`, etc.), `\'` is NOT unescaped at the TSV cell level — it belongs to the inner quoted string literal and is unescaped when parsing the composite item.
- All TSV line reading and unescaping MUST operate on raw **bytes** (not UTF-8 character readers) so arbitrary binary bytes (`0x00`, `0xFF`, non-UTF-8 sequences) in `String`/`FixedString(N)` remain lossless.

---

## 5. SQL Lexing, Identifier Quoting, Parameter Binding & Literal Formatting

### 5.1 Quote- and Comment-Aware Lexer (mirrors `coordinator-sql/src/token.rs`)

When scanning SQL for leading keywords, trailing `FORMAT`, trailing `;`, `USE <db>`, or positional `?` placeholders, clients MUST match the server's exact lexical rules:
- Single-quoted strings `'...'` (with BOTH `\'` backslash escapes AND `''` doubled quotes)
- Double-quoted identifiers `"..."` (with BOTH `\"`/`\\` backslash escapes AND `""` doubled quotes!)
- Backtick-quoted identifiers `` `...` `` (with BOTH `` \` ``/`\\` backslash escapes AND `` `` `` doubled backticks!)
- Dollar-quoted heredocs `$$...$$` and `$tag$...$tag$` where `tag` matches `[A-Za-z0-9_]*` (e.g. `$1$...$1$`)
- Line comments `-- ... \n`, `#! ... \n`, and `#  ... \n` (`#` followed by `!` or ASCII space; bare `#foo` is NOT a comment in SQL)
- Nested block comments `/* ... /* ... */ ... */`
- Note: `//` is integer division in SQL (whereas in `FORMAT sql_values` input it starts a line comment).

### 5.1.1 Safe Identifier Quoting (`quoteIdentifier`)

Because CoordinatorDB's lexer interprets backslash escapes inside `"..."` and `` `...` `` (`token.rs::quoted_ident`), `quoteIdentifier(name)` MUST escape **both** backslashes (`\` → `\\`) and double quotes (`"` → `""` or `\"`) — escaping only `"` without `\` allows SQL injection via `a\"; DROP TABLE x; --`!

### 5.2 Exact SQL Literal Encoding (for `?` binding & `FORMAT sql_values` batches)

| Value | SQL Literal |
| --- | --- |
| `NULL` / nil | `NULL` |
| `Bool` | `true` / `false` |
| `Int8`..`Int64`, `UInt8`..`UInt64` | decimal digits (`-128`, `18446744073709551615`) |
| `Int128` / `UInt128` / `Int256` / `UInt256` | `to_int128('...')` / `to_uint128('...')` / `to_int256('...')` / `to_uint256('...')` |
| `Float32` / `Float64` finite | decimal float |
| `NaN` / `+Inf` / `-Inf` | `CAST('nan' AS Float32\|Float64)` / `CAST('inf' AS ...)` / `CAST('-inf' AS ...)` |
| `Decimal` (integer, ≤15 significant digits) | plain fixed-point integer (`42`, never scientific notation or fractions) |
| `Decimal` (fractional or >15 significant digits) | `CAST('<val>' AS Decimal(<prec>, <scale>))` (prevents Float64 truncation like `19.99` → `19.98`) |
| `String` | `'...'` escaping `\0`, `\b`, `\f`, `\n`, `\r`, `\t`, `\\`, `\'` |
| Binary `[]byte` | `hex_decode('<lowercase-hex>')` |
| `Date` / `Date32` | `to_date('YYYY-MM-DD')` (`1970-01-01`..`2149-06-06`), `to_date32('YYYY-MM-DD')` outside `Date` range |
| `Time` / `Time64` | `CAST('HH:MM:SS' AS Time)` / `CAST('HH:MM:SS.ffffff' AS Time64(6))` |
| `DateTime` / `DateTime64` (UTC) | `CAST('YYYY-MM-DD HH:MM:SS' AS DateTime('UTC'))` (or `DateTime64(0, 'UTC')` outside `1970-01-01`..`2106-02-07 06:28:15`) / `CAST('...ffffff' AS DateTime64(6\|9, 'UTC'))` |
| `UUID` | `to_uuid('xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx')` |
| `Array(T)` | `[elem1, elem2, ...]` |
| `Map(K, V)` | `map()` (empty) or `map(k1, v1, k2, v2)` |

### 5.3 HTTP `param_<name>` & TSV Cell Encoding

- `NULL` → `\N` (binds `NULL` only for `{name:Nullable(T)}`, NOT `:name`/`@name`)
- `Bool` → `true` / `false`
- `Array(T)` → `[1,2,3]` / `['a','it\'s',NULL]` (plain text composite syntax, NEVER language debug formatting!)
- `Map(K, V)` → `{'a':1,'b':2}`
- `DateTime` / `DateTime64` → `YYYY-MM-DD HH:MM:SS[.ffffff[nnn]]` (UTC)
- `Decimal`, `BigInt`, `UUID`, `Date`, `IPv4`, `IPv6` → canonical base-10 / ISO / RFC text

---

## 6. Errors, HTTP Status Mapping & Retryability

Server HTTP errors follow (single-line, with control chars escaped via `OneLine` / `char::escape_default()`):

```text
CoordinatorDB::Exception [code=<int> name=<UPPER_SNAKE>]: <message>
```

| Server Error Code(s) | HTTP Status | Notes |
| --- | --- | --- |
| `AuthenticationRequired` (`5007`), `AuthenticationFailed` (`5008`) | `401` | Includes `WWW-Authenticate: Basic realm="CoordinatorDB"` |
| `ReadOnly` (`1017`), `AccessDenied` (`1106`) | `403` | — |
| `TransactionConflict` (`1110`) | `409` | Retry entire transaction from `BEGIN` |
| `TooManyQueries` (`6003`), `TooManyConnections` (`6004`) | `503` | Retryable for safe reads/ping |
| `TimeoutExceeded` (`6005`) | `504` | Retryable for safe reads/ping |
| `IoError` (`3000`), `InternalError` (`5004`) | `500` | — |
| All other engine codes (incl. `5009`/`5010`/`5011`/`1091`/`1108`) | `400` | Match by numeric `code`, NOT HTTP status! |

- Clients MUST parse `code`, `name`, `message`, preserve `raw` body and `http_status`, and expose `in_transaction` (from `X-CoordinatorDB-In-Transaction`, if present).
- Clients MUST match errors by stable numeric `code` (from [`error_codes.json`](error_codes.json)), never by message substring or string `name`.
- Category is determined by `code / 1000`: `1` = `sql`, `2` = `format`, `3` = `io`, `4` = `constraint`, `5` = `server`, `6` = `resource_limit`.
- **Retryable errors**: codes marked `"retryable": true` in `error_codes.json` (`1091`, `1108`, `1110`, `5009`, `5010`, `5011`, `6003`, `6004`, `6005`) or HTTP statuses `409`, `503`, `504`.
- Automatic client retries (when opted in) MUST ONLY retry safe/idempotent operations (`ReadOnly` `GET` queries and `Ping`), NEVER mutating `POST` writes or stateful session requests mid-transaction.

---

## 7. Streaming Batch Inserts & Format Import/Export

- Streaming row-by-row batch builders SHOULD default to `FORMAT sql_values` (`FormatSQLValues`) to preserve exact distinction between `""` / `"NULL"` vs SQL `NULL` (CoordinatorDB's `FORMAT tsv` input checks `""`, `NULL`, and `\N` **before** unescaping and treats all three as SQL `NULL`), high-precision `Decimal(38, 10)`, and 128/256-bit integers, streaming over a chunked HTTP request body in O(1) memory to avoid `TOO_MANY_PARTS`.
- `INSERT ... FORMAT <fmt>` MUST NOT have a trailing `;` before the data stream (rejected with `SYNTAX_ERROR`). Inline data (if present in `query`) precedes streamed body bytes up to the first blank line; successful inserts return `200 OK` with `Content-Length: 0`.
- Raw `Export(query, format, writer)` and `InsertReader(insertSQL, format, reader)` MUST stream bytes directly without buffering entire payloads in memory, supporting all 22 formats in [`formats.json`](formats.json).

---

## 8. Type Mapping, Text Serialization & NULL Policy

- **NULL policy**:
  - Nullable targets (`Null[T]`, `*T`, `Optional<T>`, `Option<T>`, `T | null`) MUST represent SQL `NULL` explicitly and distinguish it from empty string `""` or zero.
  - Standard database driver interfaces (`database/sql`, JDBC, DB-API 2.0) follow their ecosystem's strict NULL semantics.
- **Precision & binary fidelity**:
  - `Decimal(P, S)` MUST NOT go through IEEE-754 `float64`; note server output strips trailing fractional zeros (`1.500` → `1.5`, `2.00` → `2`).
  - `UInt64` MUST NOT overflow signed `int64`; `Int128`/`UInt128`/`Int256`/`UInt256` MUST use arbitrary-precision integers.
  - `Float16`/`BFloat16`/`Float32`/`Float64` MUST preserve `NaN`, `+Inf`, `-Inf`.
  - `String`/`FixedString(N)` MUST support arbitrary raw bytes including `0x00` and non-UTF-8 bytes (`FixedString(N)` always emits all `N` bytes including trailing NULs).
  - `DateTime`/`DateTime64` text output omits the timezone suffix (clients use `ColumnType.timezone`, defaulting to UTC).
  - `Time`/`Time64` span `-999:59:59` to `+999:59:59` (not just `00:00:00..23:59:59`).
  - `Tuple`/`Nested` non-plain field names are emitted in backticks with backslash escapes (`` Tuple(`a b` Int8, `x,y` String) ``); `QBit(E, D)` serializes as an array of `E`; `Bitmap` serializes as Base64; `JSON` omits dynamic `null` paths while preserving declared typed `null` paths.
