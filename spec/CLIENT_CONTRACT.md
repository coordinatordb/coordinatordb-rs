# CoordinatorDB Client Contract (v2.0)

Language-neutral specification for official and third-party **CoordinatorDB HTTP clients** (Go, Java/JDBC, TypeScript/JS, Python, Rust, PHP, C#, etc.), verified directly against the CoordinatorDB Rust engine (`database/`).

Machine-readable registries & conformance test vectors live alongside this document:
- [`error_codes.json`](error_codes.json) — all 147 stable engine error codes, categories, HTTP status codes, and retryability flags.
- [`formats.json`](formats.json) — all 23 built-in data formats with input/output capabilities, header modes, random-access/external-schema flags, and MIME `Content-Type`s.
- [`conformance.json`](conformance.json) — golden test vectors for DSN parsing, error parsing, `Retry-After` parsing, typed error subtype classification, `ColumnType` parsing, TSV escaping, SQL lexing, `quoteIdentifier`, `prepareForFormat`, SQL literal encoding, and HTTP `param_*` encoding.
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
- `session_close`: `1` (or `0`) on `POST` with empty body (requires `session_id`; `session_close=1` cannot be combined with `query`, `session_timeout`, `session_check`, `param_*`, or query settings).
- `<setting>` (Per-Query CoordinatorDB `SETTINGS`): CoordinatorDB's HTTP server (`http.rs`) natively accepts engine query settings as URL query parameters `&<setting>=<value>` on `GET /`, `POST /`, and streaming `INSERT` requests (e.g., `POST /?query=INSERT+INTO+...&async_insert=1&wait_for_async_insert=1`).
  - **Omission on `session_close=1`**: Clients MUST NEVER emit query settings on `session_close=1` requests (CoordinatorDB rejects `session_close=1` combined with settings with `400 INVALID_ARGUMENT`).
  - **Validation**: Clients MUST reject empty setting names or reserved HTTP query parameter names (`query`, `database`, `session_id`, `session_timeout`, `session_check`, `session_close`, or any key starting with `param_`) with `INVALID_CONFIG` before sending the request.
  - **Value formatting**: booleans encode as `"1"` / `"0"` (matching `http.rs::parse_http_bool`), integers and floats encode as base-10 strings, and strings pass through as raw UTF-8 strings (URL-encoded in the query string).
  - **Precedence**: Per-request `settings` merge over client-scoped settings (`withSetting`/`withSettings`), with per-request values winning; clients MUST emit each setting key at most once.

### 1.3 Headers, Streaming, CORS & HTTP Client Requirements

- **User-Agent**: always set `User-Agent: coordinatordb-<lang>/<version>` (or configured `client_name`) — recorded in `system.client_connections`.
- **Auth**: HTTP Basic Auth (`Authorization: Basic <base64(user:password)>`). Credentials MUST NEVER be sent in URL query parameters. CoordinatorDB rejects requests with multiple `Authorization` headers with `401 AUTHENTICATION_FAILED`, so clients MUST deduplicate headers case-insensitively.
- **Custom Headers**: clients SHOULD support extra static headers on client options and per-request/per-session headers (including forwarding session headers on `session_close=1` for reverse proxies, Cloudflare Access, API gateways, `traceparent`).
- **Optional HTTP Response Compression**: opt-in via `withCompression(bool = true)` / `Options.compression`. When enabled, clients send `Accept-Encoding: gzip` on `execute` and `export` requests (never breaking uncompressed CoordinatorDB responses) and transparently decompress responses whose `Content-Encoding` contains `gzip` in O(1) streaming fashion:
  - **PHP**: incremental `inflate_init(ZLIB_ENCODING_GZIP)` / `inflate_add()` using bundled `ext-zlib` (zero third-party deps; throw `ClientException::invalidConfig` if `ext-zlib` is unavailable when a gzip response is received).
  - **JS/TS**: `node:zlib` `createGunzip()` in the Node transport and standard `DecompressionStream("gzip")` in the Web/Fetch transport (zero third-party deps and zero `node:*` imports in `/web`).
  - **Go**: standard library `compress/gzip` (zero external deps).
  - **Rust**: optional Cargo feature `gzip` (`dep:flate2`, enabled by default) streaming/decoding gzip response bodies.
- **Query Correlation ID (`X-CoordinatorDB-Query-Id`)**: configurable via `withQueryId(id)` or `RequestOptions.queryId`. Clients validate that `id` is non-empty and contains no CR (`\r`), LF (`\n`), or NUL (`\0`) bytes, and transmit `X-CoordinatorDB-Query-Id: <id>` (CoordinatorDB ignores unknown request headers, so this never triggers `400 INVALID_ARGUMENT`). Expose the resolved ID on `ResponseMeta.queryId` (preferring a server-echoed `X-CoordinatorDB-Query-Id` header if present, otherwise falling back to the sent `queryId`) and on observability `RequestEvent` / `ResponseEvent` / `ErrorEvent`.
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
- **Health-Aware Endpoint Cooldown Circuit Breaker**:
  - Configurable via `failover_cooldown` (`failoverCooldownMs` / `FailoverCooldown`) on client options, defaulting to `5000 ms` (`5s`) when multiple endpoints are configured (`0` disables cooldown).
  - Transports track per-endpoint health state (`unhealthyUntil` monotonic timestamp + consecutive failure counter).
  - When an endpoint fails with a failover-eligible error (TCP/TLS dial failure, `5009`/`5010`/`5011`, or HTTP `502`/`503` on read-only queries and `Ping`), mark that endpoint unhealthy for `max(failoverCooldownMs, retryAfterMs ?? 0)`.
  - Candidate endpoint selection prefers healthy endpoints first, skipping cooled-down nodes without wasting `ECONNREFUSED` dials.
  - **Half-open probe fallback**: if ALL endpoints are currently in cooldown, probe starting from the endpoint whose cooldown expires soonest so recovery is immediate once a node returns.
  - **Recovery reset**: any successful response on an endpoint immediately clears its cooldown timestamp and consecutive failure counter.
  - Stateful pinned sessions (`SessionPinStore`) continue respecting session pinning without silently hopping nodes mid-session.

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

### 5.4 Safe Composable SQL Fragments / Builder

For dynamic queries (optional `WHERE` predicates, `IN (...)` lists, dynamic table/column identifiers, `ORDER BY`, and conditional clauses), native SDKs expose an **immutable SQL fragment** abstraction (`SqlFragment` / `SQLFragment`) built from trusted SQL templates and typed primitives rather than raw string concatenation:

- **Primitives**:
  - `ident` — quotes single or multi-segment identifiers (e.g. `db`, `table`, `col`) using Section 5.1.1 (`coordinator-sql/src/token.rs`), escaping **both** `\` and `"` and rejecting empty segments with `INVALID_CONFIG`.
  - `value` — formats any value as an exact CoordinatorDB SQL literal via `formatLiteral` (Section 5.2).
  - `list` — formats a comma-separated **non-empty** list of SQL literals via `formatLiteral`; MUST reject empty lists with `INVALID_CONFIG` to prevent invalid `IN ()` syntax.
  - `raw` — explicit opt-in for trusted, unescaped SQL snippets (never for untrusted user input).
  - `empty` — empty fragment sentinel for conditional composition.
- **Combinators** (all automatically skip empty/`null`/`None` fragments):
  - `join` — joins non-empty fragments with a trusted separator (e.g. `, `).
  - `and` / `or` — joins non-empty predicate fragments with ` AND ` / ` OR ` (returning an empty fragment when no non-empty conditions remain).
  - `where` — produces `WHERE <and(...)>` when at least one non-empty condition is present, or an empty fragment otherwise.
- **Idiomatic language bindings**:
  - **JS/TS (`coordinatordb-js`)**: tagged template `` sql`...` `` + `sql.ident` / `sql.list` / `sql.raw` / `sql.value` / `sql.join` / `sql.and` / `sql.or` / `sql.where` / `sql.empty`; `SqlFragment` is accepted directly by `query`, `queryAs`, `exec`, and `export`.
  - **PHP (`coordinatordb-php`)**: `CoordinatorDB\SqlFragment` + `Sql::fragment` / `Sql::ident` / `Sql::list` / `Sql::raw` / `Sql::value` / `Sql::join` / `Sql::and` / `Sql::or` / `Sql::where` / `Sql::empty`; `SqlFragment` is accepted directly by `query`, `queryAs`, `exec`, and `export`.
  - **Go (`coordinatordb-go`)**: `SQLFragment` + `SQL`, `SQLIdent`, `SQLRaw`, `SQLValue`, `SQLList`, `SQLListSlice`, `SQLJoin`, `SQLAnd`, `SQLOr`, `SQLWhere` + fluent `SQLBuilder`.
  - **Rust (`coordinatordb-rs`)**: `SqlFragment` (implementing `Deref<Target = str>` and `AsRef<str>`) + fluent `SqlBuilder`.
- **Security rules**:
  - NEVER use naive string concatenation for dynamic values or identifiers.
  - Identifiers MUST reject empty segments with `INVALID_CONFIG` and escape **both** `\` and `"` per `coordinator-sql/src/token.rs`.
  - Dynamic values and list elements MUST be formatted via exact CoordinatorDB literal formatting (`formatLiteral`, Section 5.2).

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
- **`Retry-After` Header Support**:
  - Clients MUST parse the HTTP `Retry-After` response header on error responses in both RFC 9110 formats: non-negative integer delta-seconds (e.g., `"5"` → `5000 ms`, `"0"` → `0 ms`) AND IMF-fixdate HTTP-date (e.g., `"Wed, 21 Oct 2026 07:28:00 GMT"` → `max(0, target - now)` ms). Empty, negative, or unparseable values yield absent/`null`.
  - Expose `retryAfterMs` / `RetryAfter` (`?int` in PHP, `number | undefined` in JS/TS, `time.Duration` in Go, `Option<Duration>` in Rust) on server errors (`CoordinatorException` / `CoordinatorError` / `ServerError`).
  - `RetryTransport` MUST honor `retryAfterMs` when present, bounded by `maxBackoffMs` (when `maxBackoffMs > 0`) or a sensible upper cap, and MUST NEVER sleep past the caller's timeout, `context.Context` deadline, or `AbortSignal`.
  - Golden conformance vectors for delta-seconds `Retry-After` parsing live in [`conformance.json`](conformance.json) under `"retry_after"`.
- Automatic client retries (when opted in) MUST ONLY retry safe/idempotent operations (`ReadOnly` `GET` queries and `Ping`), NEVER mutating `POST` writes or stateful session requests mid-transaction.

---

## 7. Streaming Batch Inserts & Format Import/Export

- Streaming row-by-row batch builders SHOULD default to `FORMAT sql_values` (`FormatSQLValues`) to preserve exact distinction between `""` / `"NULL"` vs SQL `NULL` (CoordinatorDB's `FORMAT tsv` input checks `""`, `NULL`, and `\N` **before** unescaping and treats all three as SQL `NULL`), high-precision `Decimal(38, 10)`, and 128/256-bit integers, streaming over a chunked HTTP request body in O(1) memory to avoid `TOO_MANY_PARTS`.
- `INSERT ... FORMAT <fmt>` MUST NOT have a trailing `;` before the data stream (rejected with `SYNTAX_ERROR`). Inline data (if present in `query`) precedes streamed body bytes up to the first blank line; successful inserts return `200 OK` with `Content-Length: 0`.
- Raw `Export(query, format, writer)` and `InsertReader(insertSQL, format, reader)` MUST stream bytes directly without buffering entire payloads in memory, supporting all 23 formats in [`formats.json`](formats.json).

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

---

## 9. Public Client API Contract (v2.0 — Immutable Scoped Client & Short Methods)

Sections 1–8 define the wire protocol, DSN rules, streaming formats, lexing, error codes, and type semantics. Section 9 defines the canonical **v2.0 Variant 3 API ("Immutable Scoped Client (`with*`) + Short Methods")** — inspired by Go `pgx` and modern HTTP SDKs — for native SDKs (**PHP, JS/TS, Go, Rust**). Standard language driver interfaces — Go's `database/sql/driver` (`driver_sql.go` / `stdlib/`) and Java's `java.sql.*` (JDBC 4.2) — keep their fixed standard-library signatures.

> **Clean-Slate Direct API Policy (Variant 3)**: Every execution, session, and transaction operation lives directly on `Client`, `Session`, and `Tx` as short, composable methods — with **zero** intermediate domain service wrapper classes or legacy v1 aliases (`Open`, `fromDsn`, `queryAll`, `queryOne`, `queryMaybeOne`, `queryScalar`, `exportStream`, `exportBytes`, `exportToResource`, `insertStream`, `prepareBatch`, `newSession`, `beginTx`, `serverVersion`). Request modifiers (`database`, `readOnly`, `timeout`, `headers`, `settings`, `compression`, `queryId`, `hook`, `rawStrings`) are attached via immutable `with*` clones so 95% of calls require no `RequestOptions` object at all.

### 9.1 Entrypoint, Lifecycle & Immutable Scoped Clones (`with*`)

#### Root `Client` Entrypoint
Clients expose a single canonical connection entrypoint accepting a DSN string (Section 2), structured options, and (in PHP) a plain config array:
- **PHP**: `Client::connect(string|ClientOptions|array $config = []): self` — accepts a DSN string, a plain associative config array (e.g. `['addr' => '127.0.0.1:24702', 'database' => 'analytics', 'user' => 'app', 'password' => 'secret']`), or a `ClientOptions` object.
- **JS/TS**: `Client.connect(optionsOrDsn?: ClientOptions | string): Client` plus top-level exported `connect(optionsOrDsn?: ClientOptions | string): Client`.
- **Go**: `coordinatordb.Connect(dsn string) (*Client, error)` and `coordinatordb.NewClient(opts *Options) (*Client, error)`.
- **Rust**: `Client::connect(dsn: &str) -> Result<Client>`, `Client::from_options(opts: Options) -> Result<Client>`, and `Client::with_transport(opts: Options, transport: Arc<dyn Transport>) -> Result<Client>`.

#### Lifecycle & Health/Info on `Client`
- **Lifecycle & inspection**: `close()`, `isClosed()`, `config()`, `transport()`.
- **Health & server info**:
  - `ping() -> PingResult` — performs health check per Section 1.4 and returns `PingResult` (`ok`, `message`, `latencyMs` / `latency`, `endpoint`).
  - `version() -> string` — executes `SELECT version()` and returns the CoordinatorDB server version string.

#### Immutable Scoped Client Modifiers (`with*`)
Clients support immutable, zero-overhead scoped clones for multi-tenant databases, read replicas, per-call timeouts, tracing headers, per-query engine settings, response compression, correlation IDs, observability hooks, and lossless binary string decoding (all inherited into `Session` and `Tx` created from the scoped client):
- `withDatabase(db)` — override target database.
- `withReadOnly(bool = true)` — toggle read-only mode (`GET` queries / `BEGIN READ ONLY`).
- `withTimeout(ms / duration)` — override per-request query/socket timeout.
- `withHeaders(headers)` / `withHeader(name, value)` — merge/override custom headers case-insensitively without mutating parent headers.
- `withSetting(name, value)` / `withSettings(map)` — attach CoordinatorDB per-query `SETTINGS` emitted as `&<name>=<val>` (Section 1.2; validated against empty/reserved keys, omitted on `session_close=1`, bools encoded as `"1"`/`"0"`).
- `withCompression(bool = true)` — toggle optional `Accept-Encoding: gzip` + O(1) streaming `Content-Encoding: gzip` decompression (also configurable via `Options.compression`; Section 1.3).
- `withQueryId(id)` — attach `X-CoordinatorDB-Query-Id` correlation header (validated non-empty, no CR/LF/NUL; Section 1.3).
- `withHook(hook)` — attach lifecycle observability hooks (`onBeforeRequest`, `onAfterResponse`, `onError`; Section 9.6) without mutating parent hooks, auto-redacting `Authorization`.
- `withRawStrings(bool = true)` — decode `String` / `FixedString(N)` columns as lossless raw binary bytes without needing a per-call `RequestOptions` object.
- **PHP-specific**: `withBigIntUInt64(bool = true)` — decode `UInt64` values as arbitrary-precision string/BigInt representations when needed.

Client options also expose `failoverCooldownMs` / `FailoverCooldown` (default `5000 ms` for multi-endpoint configs; `0` disables the Section 2.0 endpoint cooldown circuit breaker).

Because of `with*` scoping, 95% of calls never need a `RequestOptions` object at all:

```php
$db = Client::connect('coordinatordb://app:secret@127.0.0.1:24702/app');
$analytics = $db->withDatabase('analytics')->withReadOnly()->withTimeout(5_000);
$rows = $analytics->query('SELECT * FROM events WHERE kind = ?', ['buy'])->all();
```

#### Shared Connection Pool & Non-Owning Close Semantics
- Every `with*` modifier MUST return a new immutable `Client` sharing the **single underlying HTTP transport / connection pool** (and cluster endpoint failover state) as the root client — never creating a second connection pool.
- Only the root `Client` (created by `connect` / `NewClient` / `from_options`) owns the shared transport pool (alternatively, implementations MAY use atomic reference counting over the shared transport).
- Calling `close()` on a scoped clone MUST NOT tear down or close the shared transport pool still in use by the root client or sibling clones (non-owning close). Closing the root client releases the underlying pool (or releases the root's reference).

#### Documentation & Quick Start Ergonomics
- README Quick Starts MUST open with a 1-line `connect('coordinatordb://...')`, demonstrate scoped clones (`withDatabase`, `withReadOnly`, `withTimeout`), and use short direct methods (`query`, `exec`, `insert`, `batch`, `export`, `session`, `transaction`) with **zero** `new *Options(...)` clutter.
- In PHP 8.2+, optional call parameters SHOULD accept plain arrays or flat named arguments (e.g. `$db->batch('events', columns: ['id', 'kind'], batchSize: 5_000)`, `$db->transaction($fn, retries: 3)`).

### 9.2 Unified `Executor` Interface (`Client`, `Session`, `Tx`)

`Client`, `Session`, and `Tx` all implement the exact same **5-method `Executor` interface / trait**, so application and repository code can accept an `Executor` transparently whether running statelessly, in a stateful session, or inside an ACID transaction:

| # | Method | Return Type | Behavior & Invariants |
| --- | --- | --- | --- |
| 1 | `query(sql, params?, options?)` | `QueryResult` | Executes a result-producing statement (`SELECT`, `WITH ... SELECT`, `SHOW`, `DESCRIBE`, `EXPLAIN`, `... RETURNING`, etc.) and returns an O(1) lazy streaming `QueryResult`. |
| 2 | `exec(sql, params?, options?)` | `ExecResult` | Executes DDL/DML and drains the HTTP response body to surface mid-stream `HTTP 200` errors (Section 1.3), returning `ExecResult`. |
| 3 | `insert(table, data, format?, options?)` | `InsertResult` | Inserts into `table` (ALWAYS quoted via `quoteIdentifier`, Section 5.1.1). Accepts **either** row arrays/iterables/generators (streaming in O(1) memory via `Format::SqlValues` default or `Format::Tsv`, safely quoting identifiers) **or** raw formatted bytes/streams (`Parquet`, `JsonLines`, `Csv`, `ArrowStream`, `Xlsx`, or any input format in [`formats.json`](formats.json)). |
| 4 | `batch(target, ...)` | `Batch` | Opens an O(1)-memory streaming chunked batch builder targeting either a table name (`'events'`, quoted via `quoteIdentifier`) or a full `INSERT INTO ...` statement. `Batch` exposes `append`, `appendAssoc` / `appendObject`, `flush`, `send() -> InsertResult`, `abort`, and `rowsSent`. |
| 5 | `export(sql, format, params?, options?)` | `ExportResult` | Streams any of the 23 output formats in [`formats.json`](formats.json) without buffering the full payload in memory, returning `ExportResult`. |

#### Parameter Auto-Detection (PHP & JS/TS)
To eliminate separate positional vs. named execution methods, `query()`, `exec()`, and `export()` inspect `params` automatically:
- **Sequential list / array** (`array_is_list` in PHP, `Array.isArray` in JS/TS) → positional `?` placeholders substituted client-side via Section 5.2 SQL literal encoding.
- **Associative array / plain object** → HTTP `param_<name>` named parameters encoded per Section 5.3.
- **Optional per-call options** (`RequestOptions`, `InsertOptions`, `BatchOptions`, plain options object/array, or PHP 8.2 named arguments) support one-off overrides (`database`, `readOnly`, `timeoutMs`, `headers`, `settings`, `queryId`, `rawStrings`, `bigIntUInt64`) as well as explicit `params` (named) + `args` (positional) when a single statement mixes both binding styles. Per-request `settings` merge over client-scoped `withSetting`/`withSettings` with per-request values winning (including on `InsertOptions` and `BatchOptions`, e.g., `async_insert` / `wait_for_async_insert`).

#### Language-Idiomatic Signatures (Go & Rust)
- **Go**:
  - `Executor` interface implemented identically by `*Client`, `*Session`, and `*Tx`:
    - `Query(ctx context.Context, sql string, opts ...QueryOption) (*QueryResult, error)`
    - `Exec(ctx context.Context, sql string, opts ...QueryOption) (*ExecResult, error)`
    - `Insert(ctx context.Context, table string, data any, opts ...InsertOption) (*InsertResult, error)`
    - `Batch(ctx context.Context, target string, opts ...BatchOption) (*Batch, error)`
    - `Export(ctx context.Context, sql string, format Format, opts ...QueryOption) (*ExportResult, error)`
  - Functional options: `WithArgs(...)`, `WithParam(name, value)`, `WithParams(map)`, `WithReadOnly()`, `WithTimeout(d)`, `WithHeader(k, v)`, `WithHeaders(m)`, `WithSetting(k, v)`, `WithSettings(m)`, `WithQueryID(id)`, `WithDatabase(db)`, `WithFormat(fmt)`, `WithRawStrings()`.
- **Rust**:
  - `Executor` trait implemented identically by `Client`, `Session`, and `Tx`:
    - `query(sql)`, `exec(sql)`, `insert(table, data)`, `batch(target)`, `export(sql, format)` return fluent builders (implementing `IntoFuture` or `.send().await`) supporting `.args(...)`, `.params(...)`, `.options(...)`, `.setting(k, v)` / `.settings(...)`, `.query_id(id)`, and `.format(...)`, resolving to `QueryResult`, `ExecResult`, `InsertResult`, `Batch`, and `ExportResult`.

#### Direct Typed Auto-Mapping & Hydration Across Native SDKs
Each native SDK provides ergonomic, streaming-friendly typed row hydration directly on `Executor` (`Client`, `Session`, `Tx`) and/or `QueryResult`:
- **PHP (`coordinatordb-php`)**: `queryAs(string $dtoClass, string $sql, array $params = [], RequestOptions|array|null $options = null): QueryResult` directly on `ExecutorInterface` (`Client`, `Session`, `Tx`), returning a `QueryResult` already bound via `->as($dtoClass)` so `all()`, `one()`, `first()`, and `foreach` yield typed DTO instances directly.
- **JS/TS (`coordinatordb-js`)**: runtime row mapping and class hydration on `QueryResult<T>` via `map<U>(mapper: (row: T) => U): QueryResult<U>` and `as<U>(ctor: (new (row: any) => U) | ((row: T) => U)): QueryResult<U>` (supporting both ES classes and mapper functions in O(1) streaming memory), plus direct `queryAs<U>(ctorOrMapper, sql, params?, options?)` on `Executor` (`Client`, `Session`, `Tx`).
- **Go (`coordinatordb-go`)**: direct one-liner package-level generic helpers accepting any `Executor` (`*Client`, `*Session`, `*Tx`):
  - `QueryAll[T](ctx, exec, sql, opts...) ([]T, error)`
  - `QueryOne[T](ctx, exec, sql, opts...) (T, error)`
  - `QueryFirst[T](ctx, exec, sql, opts...) (T, bool, error)`
  - `QueryScalar[T](ctx, exec, sql, opts...) (T, error)`
  - `QueryColumn[T](ctx, exec, sql, col, opts...) ([]T, error)`
- **Rust (`coordinatordb-rs`)**: zero-dependency `FromRow` trait (`fn from_row(row: &Row) -> Result<Self>`) AND optional Cargo feature `serde` (`default = ["gzip", "serde"]`, `serde = ["dep:serde", "dep:serde_json"]`) providing `Row::deserialize<T: DeserializeOwned>(&self) -> Result<T>`, `QueryResult::all_as<T>()`, `QueryResult::one_as<T>()`, `QueryResult::first_as<T>()`, and direct `query_as<T>(sql)` / `query_as_with<T>(sql, opts)` on `Client`, `Session`, and `Tx`. Both `cargo test --no-default-features` and `cargo test --all-features` MUST compile and pass.

### 9.3 Rich Result Objects & `ResponseMeta`

Every `query`, `exec`, `insert`, and `export` returns a typed result object carrying `ResponseMeta` via `meta()`:

| Field | Type | Description |
| --- | --- | --- |
| `endpoint` | `string` | Base URL of the responding CoordinatorDB node (e.g. `http://127.0.0.1:24702`). |
| `durationMs` / `duration` | number / duration | End-to-end elapsed time of the request/execution. |
| `httpStatus` | `int` | HTTP status code returned by the server (e.g. `200`). |
| `inTransaction` | optional `bool` | Parsed from `X-CoordinatorDB-In-Transaction` (`true`/`false` inside sessions; absent/null on stateless requests). |
| `queryId` | optional `string` | Resolved query correlation ID (server-echoed `X-CoordinatorDB-Query-Id` if present, otherwise the client-supplied `queryId`; absent/null if neither was set). |

#### Result Types

- **`QueryResult`** (O(1) lazy streaming cursor + ergonomic collectors; collectors automatically close the stream on completion or error):
  - Streaming iteration: `Iterator` / `foreach` (PHP), `AsyncIterable` / `for await` (JS/TS), `Next()` + `Scan(...)` (Go), `next_row()` / `Stream` (Rust).
  - `all()` — materialize all remaining rows.
  - `one()` — expect **exactly 1** row; return/throw `NO_ROWS` if 0 rows or `TOO_MANY_ROWS` if >1 row.
  - `first()` — return the first row, or `null` / `None` / `(zero, false)` when 0 rows (cleanly closing any remaining stream).
  - `scalar()` — return column 0 of the single row (failing with `NO_ROWS` if 0 rows).
  - `column(nameOrIdx)` — collect all values of a single column by name or 0-based index.
  - `columns()` — ordered column names; `columnTypes()` — parsed `ColumnType` descriptors; `meta()` — `ResponseMeta`; `close()` — release stream/connection.
  - Typed row mapping:
    - **PHP**: `as(DTO::class)` on `QueryResult`, plus direct `queryAs(DTO::class, ...)` on `ExecutorInterface` (`Client`, `Session`, `Tx`).
    - **Go**: package-level generics on `QueryResult` (`All[T](res)`, `One[T](res)`, `First[T](res)`, `Scalar[T](res)`, `Column[T](res, col)`) AND direct `Executor` helpers (`QueryAll[T]`, `QueryOne[T]`, `QueryFirst[T]`, `QueryScalar[T]`, `QueryColumn[T]`).
    - **JS/TS**: `map<U>(mapper)` and `as<U>(ctorOrMapper)` on `QueryResult<T>` (O(1) streaming), plus direct `queryAs<U>(ctorOrMapper, ...)` on `Executor` and generic `<T>` (`query<T>(...)` / `all<T>()` / `one<T>()` / `first<T>()` / `scalar<T>()`).
    - **Rust**: zero-dep `FromRow` trait and optional `serde` feature (`Row::deserialize<T>()`, `all_as<T>()`, `one_as<T>()`, `first_as<T>()`, plus direct `query_as<T>` / `query_as_with<T>` on `Client`, `Session`, `Tx`).
- **`ExecResult`**: exposes `endpoint`, `durationMs` / `duration`, `httpStatus`, `inTransaction`, and `meta(): ResponseMeta`.
- **`InsertResult`**: exposes `rowsSent`, `batches`, `durationMs` / `duration`, `endpoint`, and `meta(): ResponseMeta`.
- **`ExportResult`**: exposes `stream()`, `bytes()`, `saveTo(path)` (ONLY where a filesystem exists; **NOT** in JS `/web`), `writeTo(writer)`, `meta(): ResponseMeta`, and `close()`.
- **`PingResult`** (Section 1.4, returned by `client.ping()`): `{ ok, message, latencyMs / latency, endpoint }`.

### 9.4 Typed Server Error Hierarchy

Every server error inherits from or wraps the base `CoordinatorError` / `CoordinatorException` with full numeric `ErrorCode` metadata (`code`, `name`, `message`, `raw`, `httpStatus`, `inTransaction`, `retryAfterMs` / `RetryAfter`, `category`, `isRetryable()`, `hasCode(code)`). In addition, clients MUST classify every server error deterministically into one of the typed subtypes below, evaluated in **strict top-to-bottom precedence**:

| Precedence | Subtype ID | Match Rule (Server Code / HTTP Status) | Representative Codes & Meaning |
| --- | --- | --- | --- |
| 1 | `authentication` | `code ∈ {5007, 5008}` OR `httpStatus == 401` | `5007` `AUTHENTICATION_REQUIRED`, `5008` `AUTHENTICATION_FAILED` |
| 2 | `permission` | `code ∈ {1017, 1106}` OR `httpStatus == 403` | `1017` `READ_ONLY`, `1106` `ACCESS_DENIED` |
| 3 | `transaction_conflict` | `code == 1110` OR `httpStatus == 409` | `1110` `TRANSACTION_CONFLICT` (MVCC write conflict; retry transaction) |
| 4 | `constraint_violation` | `4000 <= code <= 4999` (`constraint` category) | `4000` `CONSTRAINT_VIOLATION`, `4004` `CHECK_VIOLATION`, `4005` `UNIQUE_VIOLATION`, `4006` `FOREIGN_KEY_VIOLATION` |
| 5 | `rate_limit` | `code == 1091` OR `6000 <= code <= 6999` (`resource_limit` category, e.g. `6001..6009`) OR `httpStatus ∈ {503, 504}` | `1091` `TOO_MANY_PARTS`, `6001..6009` (`TOO_MANY_QUERIES`, `TOO_MANY_CONNECTIONS`, `TIMEOUT_EXCEEDED`, async insert queue/timeout, memory limits), raw HTTP `503`/`504` |
| 6 | `cluster_failover` | `code ∈ {5009, 5010, 5011}` | `5009` `NO_METASTORE_QUORUM`, `5010` `NOT_METASTORE_LEADER`, `5011` `SHARD_FAILOVER_IN_PROGRESS` |
| 7 | `sql` | Remaining `1000 <= code <= 1999` | `1001` `SYNTAX_ERROR`, `1002` `UNKNOWN_TABLE`, `1003` `UNKNOWN_COLUMN`, `1018` `TYPE_MISMATCH`, etc. |
| 8 | `coordinator` | Any other server error | `2000..2999` (`format`), `3000..3999` (`io`), remaining `5000..5999` (`server`, e.g. `5004` `INTERNAL_ERROR`), unparsed proxy responses (e.g. HTTP `502 Bad Gateway`) |

Client-side and transport failures map to two non-server subtypes:
- **`connection`**: transport, DNS, TCP/TLS dial, socket timeout, and mid-stream EOF errors (exposing `dialFailed` and `timedOut` indicators for failover decisions).
- **`client`**: client lifecycle, configuration, and cursor contract errors (`NO_ROWS`, `TOO_MANY_ROWS`, `CLOSED`, `INVALID_CONFIG`, `SESSION_BUSY`).

All 20 golden conformance vectors for server error subtype classification live in [`conformance.json`](conformance.json) under `"error_subtypes"`.

### 9.5 Scoped Sessions, Transactions & Savepoints

Sessions and transactions are created directly on `Client` (and nested transactions on `Session`), inheriting any active `with*` scope (database, read-only, timeout, headers, hooks, raw strings).

#### Direct Session & Transaction Methods on `Client`
- **`session(fn, ...)`**: opens a stateful `Session`, invokes `fn(session)`, returns `fn`'s result, and **ALWAYS** closes the session (`POST /?session_id=<id>&session_close=1`) in `finally` / `defer` / drop-guard — even on exceptions or panics.
- **`openSession(...) -> Session`**: opens a manual stateful `Session` handle whose `close()` is owned by the caller.
- **`transaction(fn, ...)`**: scoped ACID transaction callback:
  1. Executes `BEGIN` (or `BEGIN READ ONLY` when `readOnly` is active).
  2. Invokes `fn(tx)`.
  3. Executes `COMMIT` on normal completion, or best-effort `ROLLBACK` on error/panic (re-throwing/returning the original error).
  4. Closes owned sessions on completion.
  5. When `retries > 0`, automatically re-runs the entire callback from `BEGIN` with exponential backoff + jitter whenever `TransactionConflict` (`1110` / HTTP `409`) occurs.
- **`beginTransaction(...) -> Tx`**: starts a manual interactive `Tx` handle whose `commit()` / `rollback()` is owned by the caller.

#### `Session` Surface (implements `Executor`)
- **Unified `Executor` methods**: `query`, `exec`, `insert`, `batch`, `export` (bound to this session).
- **Nested transactions**: `transaction(fn, ...)` and `beginTransaction(...)` (borrowing this session without closing it on commit/rollback).
- **Typed session state & prepared statements** (all quoting identifiers via `quoteIdentifier` and values via Section 5.2 SQL literals):
  - `useDatabase(db)` → `USE <quoted_db>`
  - `set(setting, value)` → `SET <quoted_setting> = <sql_literal>`
  - `prepare(name, sql)` → `PREPARE <quoted_name> AS <sql>`
  - `executePrepared(name, args?)` → `EXECUTE <quoted_name> [(<sql_literals...>)]`
  - `deallocate(name)` → `DEALLOCATE PREPARE <quoted_name>`
- **Lifecycle & inspection**: `id()`, `inTransaction()`, `isClosed()`, `close()` (closes any active streaming cursor first per Section 3.6 before sending `POST /?session_id=<id>&session_close=1`).

#### `Tx` Surface (implements `Executor`)
- **Unified `Executor` methods**: `query`, `exec`, `insert`, `batch`, `export` (bound to this transaction).
- **Savepoints** (reject empty or whitespace-only `name` and quote `name` via `quoteIdentifier`):
  - **PHP & JS/TS**: `savepoint(name, fn?)` — passing `fn` executes `SAVEPOINT <quoted>`, invokes `fn(tx)`, runs `RELEASE SAVEPOINT <quoted>` on success, or runs `ROLLBACK TO SAVEPOINT <quoted>` on exception and propagates the original error; omitting `fn` creates a manual savepoint. Pair with `rollbackTo(name)` and `releaseSavepoint(name)`.
  - **Go & Rust**: `Savepoint` / `WithSavepoint` + `RollbackTo` / `ReleaseSavepoint` (Go); `savepoint` / `with_savepoint` + `rollback_to` / `release_savepoint` (Rust).
- **Transaction control & inspection**:
  - `commit()` — executes `COMMIT` (and closes owned session on success; per Section 3.5, MUST NOT mark a borrowed session's `Tx` closed if `COMMIT` fails so subsequent `rollback()` still works cleanly).
  - `rollback()` — executes `ROLLBACK` (and closes owned session).
  - `sessionId()` — underlying session identifier.
  - `inTransaction()` — current server-reported transaction state.

### 9.6 Lifecycle Observability Hooks & Platform Guarantees

#### Lifecycle Observability Hooks
Clients support pluggable observability hooks configured on options or attached immutably via `client.withHook(hook)` (multiple hooks execute in registration order):
- **`onBeforeRequest(event)`**: invoked immediately before dispatching an HTTP request (`method`, `endpoint`, `path`, `database`, `sql`, `readOnly`, `sessionId`, `queryId`, `headers`). `Authorization` headers MUST be redacted automatically before exposure to hooks so credentials are never leaked.
- **`onAfterResponse(event)`**: invoked when a successful HTTP response header/body completes (`endpoint`, `httpStatus`, `durationMs` / `duration`, `inTransaction`, `queryId`, plus request context).
- **`onError(event)`**: invoked when a request fails with a transport or server error (`error`, `endpoint`, `httpStatus`, `durationMs` / `duration`, `queryId`, plus request context).

Hook callbacks MUST be isolated against panics/exceptions so a faulty hook NEVER breaks connection cleanup, session closing, or transaction rollback guarantees.

#### Preserved Hardened v2 Infrastructure & Platform Guarantees
- **Contract registries**: All SDKs MUST stay verified against all **147** error codes in [`error_codes.json`](error_codes.json), all **23** formats in [`formats.json`](formats.json), and all test vectors (including all **20** `error_subtypes` vectors and all `retry_after` vectors) in [`conformance.json`](conformance.json).
- **Zero third-party runtime dependencies** in PHP (`composer.json`), JS/TS (`package.json`), Go (`go.mod`), and Python (`pyproject.toml`, with optional extras `arrow`, `pandas`, `polars` and built-in PEP 249 `coordinatordb.dbapi`) — standard library / runtime built-ins only. In Rust (`coordinatordb-rs`), `gzip` (`dep:flate2`) and `serde` (`dep:serde`, `dep:serde_json`) are optional Cargo features (enabled by default); both `cargo test --no-default-features` and `cargo test --all-features` MUST compile and pass.
- **JS/TS `/web` entrypoint** MUST contain **zero `node:*` imports** and MUST omit filesystem-only helpers (`ExportResult.saveTo`).
- **PHP 8.2+ `unread_bytes` stream fidelity**: `HttpByteStream::readRawSocket()` and `SocketHttpTransport::isPooledSocketAlive()` MUST account for `stream_get_meta_data()['unread_bytes']` alongside `stream_select()` so buffered TLS/chunked bytes never stall or truncate reads.
- **Standard driver compatibility**: Go `database/sql` (`driver_sql.go` + `stdlib/`), JDBC 4.2 (`coordinatordb-jdbc`), and Python PEP 249 DB-API 2.0 (`coordinatordb.dbapi`) stay 100% compatible with their standard driver contracts.

### 9.7 Cross-Language Idiom Matrix

| Concept | PHP (`coordinatordb-php`) | JS/TS (`coordinatordb-js`) | Go (`coordinatordb-go`) | Rust (`coordinatordb-rs`) | Python (`coordinatordb-py`) | JDBC (`coordinatordb-jdbc`) |
| --- | --- | --- | --- | --- | --- | --- |
| Entrypoint | `Client::connect($dsnOrArrayOrOpts)` | `Client.connect(optsOrDsn)` / `connect(...)` | `Connect(dsn)` / `NewClient(opts)` | `Client::connect(dsn)` / `Client::from_options(opts)` / `Client::with_transport(...)` | `Client.connect(...)` / `connect(...)` / `AsyncClient.connect(...)` / `async_connect(...)` | `DriverManager.getConnection("jdbc:coordinatordb://...")` |
| Lifecycle & Health | `close()`, `isClosed()`, `config()`, `transport()`, `ping()`, `version()` | `close()`, `isClosed()`, `config()`, `transport()`, `ping()`, `version()` | `Close()`, `IsClosed()`, `Config()`, `Transport()`, `Ping(ctx)`, `Version(ctx)` | `close()`, `is_closed()`, `config()`, `transport()`, `ping()`, `version()` | `close()`, `is_closed()`, `config()`, `transport()`, `ping()`, `version()` | `close()`, `isClosed()`, `isValid(timeout)`, `getDatabaseProductVersion()` |
| Scoped Clones (`with*`) | `withDatabase`, `withReadOnly`, `withTimeout`, `withHeaders`, `withHeader`, `withSetting`, `withSettings`, `withCompression`, `withQueryId`, `withHook`, `withRawStrings`, `withBigIntUInt64` | `withDatabase`, `withReadOnly`, `withTimeout`, `withHeaders`, `withHeader`, `withSetting`, `withSettings`, `withCompression`, `withQueryId`, `withHook`, `withRawStrings` | `WithDatabase`, `WithReadOnly`, `WithTimeout`, `WithHeaders`, `WithHeader`, `WithSetting`, `WithSettings`, `WithCompression`, `WithQueryID`, `WithHook`, `WithRawStrings` | `with_database`, `with_read_only`, `with_timeout`, `with_headers`, `with_header`, `with_setting`, `with_settings`, `with_compression`, `with_query_id`, `with_hook`, `with_raw_strings` | `with_database`, `with_read_only`, `with_timeout`, `with_headers`, `with_header`, `with_setting`, `with_settings`, `with_compression`, `with_query_id`, `with_hook`, `with_raw_strings` | Connection setters (`setCatalog`, `setReadOnly`, `setNetworkTimeout`) |
| `Executor` (on `Client`, `Session`, `Tx`) | `query`, `queryAs`, `exec`, `insert`, `batch`, `export` | `query`, `queryAs`, `exec`, `insert`, `batch`, `export` | `Query`, `Exec`, `Insert`, `Batch`, `Export` + generic `QueryAll[T]`, `QueryOne[T]`, `QueryFirst[T]`, `QueryScalar[T]`, `QueryColumn[T]` | `query`, `query_as<T>`, `query_as_with<T>`, `exec`, `insert`, `batch`, `export` | `query`, `query_as`, `exec`, `insert`, `batch`, `export` (plus optional `query_arrow`, `query_df`, `query_polars`, `insert_arrow`, `insert_df`) | `Statement` / `PreparedStatement` (`executeQuery`, `executeUpdate`, `addBatch`/`executeBatch`) |
| Sessions on `Client` | `session($fn, ...)`, `openSession(...)` | `session(fn, opts?)`, `openSession(opts?)` | `Session(ctx, fn, opts...)`, `OpenSession(ctx, opts...)` | `session(fn, ...)`, `open_session(...)` | `session(...)` (context manager / callback), `open_session(...)` | `java.sql.Connection` session lifecycle |
| `Session` Surface | `Executor` + `transaction`, `beginTransaction`, `useDatabase`, `set`, `prepare`, `executePrepared`, `deallocate`, `id`, `inTransaction`, `isClosed`, `close` | `Executor` + `transaction`, `beginTransaction`, `useDatabase`, `set`, `prepare`, `executePrepared`, `deallocate`, `id`, `inTransaction`, `isClosed`, `close` | `Executor` + `Transaction`, `BeginTransaction`, `UseDatabase`, `Set`, `Prepare`, `ExecutePrepared`, `Deallocate`, `ID`, `InTransaction`, `IsClosed`, `Close` | `Executor` + `transaction`, `begin_transaction`, `use_database`, `set`, `prepare`, `execute_prepared`, `deallocate`, `id`, `in_transaction`, `is_closed`, `close` | `Executor` + `transaction`, `begin_transaction`, `use_database`, `set`, `prepare`, `execute_prepared`, `deallocate`, `id`, `in_transaction`, `is_closed`, `close` | `java.sql.Connection` (`setCatalog`, `prepareStatement`, `close`) |
| Transactions on `Client` / `Session` | `transaction($fn, ...)`, `beginTransaction(...)` | `transaction(fn, opts?)`, `beginTransaction(opts?)` | `Transaction(ctx, fn, opts...)`, `BeginTransaction(ctx, opts...)` | `transaction(fn, ...)`, `begin_transaction(...)` | `transaction(...)` (context manager / callback), `begin_transaction(...)` | `setAutoCommit(false)`, `commit()`, `rollback()` |
| `Tx` Surface | `Executor` + `savepoint($name, $fn?)`, `rollbackTo`, `releaseSavepoint`, `commit`, `rollback`, `sessionId`, `inTransaction` | `Executor` + `savepoint(name, fn?)`, `rollbackTo`, `releaseSavepoint`, `commit`, `rollback`, `sessionId`, `inTransaction` | `Executor` + `Savepoint`, `WithSavepoint`, `RollbackTo`, `ReleaseSavepoint`, `Commit`, `Rollback`, `SessionID`, `InTransaction` | `Executor` + `savepoint`, `with_savepoint`, `rollback_to`, `release_savepoint`, `commit`, `rollback`, `session_id`, `in_transaction` | `Executor` + `savepoint` (context manager / callback), `rollback_to`, `release_savepoint`, `commit`, `rollback`, `session_id`, `in_transaction` | `setSavepoint`, `rollback(sp)`, `releaseSavepoint`, `commit`, `rollback` |
| Params & Options | List → `?`; assoc → `param_*`; optional `RequestOptions`/`InsertOptions`/`BatchOptions` (incl. `settings`, `queryId`), array, or PHP 8.2 named args | Array → `?`; object → `param_*`; optional trailing `RequestOptions`/`InsertOptions`/`BatchOptions` (incl. `settings`, `queryId`) | Functional opts: `WithArgs`, `WithParam(s)`, `WithReadOnly`, `WithTimeout`, `WithHeader(s)`, `WithSetting(s)`, `WithQueryID`, `WithDatabase`, `WithFormat`, `WithRawStrings` | Fluent builders: `.args(...)`, `.params(...)`, `.options(...)`, `.setting(...)` / `.settings(...)`, `.query_id(...)`, `.format(...)` | Sequence → `?`; mapping → `param_*`; optional `RequestOptions`/`InsertOptions`/`BatchOptions` (incl. `settings`, `query_id`) or keyword args | `PreparedStatement` `?` placeholders |
| `QueryResult` | `foreach`, `all`, `one`, `first`, `scalar`, `column`, `as(DTO::class)`, `columns`, `columnTypes`, `meta`, `close` | `for await`, `map<U>`, `as<U>`, `all<T>`, `one<T>`, `first<T>`, `scalar<T>`, `column`, `columns`, `columnTypes`, `meta`, `close` | `Next`/`Scan`, `All`, `One`, `First`, `Scalar`, `Column`, `Columns`, `ColumnTypes`, `Meta`, `Close` + generic `All[T]`, `One[T]`, `First[T]`, `Scalar[T]`, `Column[T]` | `next_row`, `FromRow`, `Row::deserialize<T>`, `all_as<T>`, `one_as<T>`, `first_as<T>`, `all`, `one`, `first`, `scalar`, `column`, `columns`, `column_types`, `meta`, `close` | `for row in res` / `async for`, `all`, `one`, `first`, `scalar`, `column`, `as_type(DTO)`, `map(fn)`, `columns`, `column_types`, `meta`, `close` | `java.sql.ResultSet` |
| Result Types | `ExecResult`, `InsertResult`, `ExportResult` (`meta(): ResponseMeta`), `PingResult` | `ExecResult`, `InsertResult`, `ExportResult` (`meta(): ResponseMeta`), `PingResult` | `*ExecResult`, `*InsertResult`, `*ExportResult` (`Meta() ResponseMeta`), `*PingResult` | `ExecResult`, `InsertResult`, `ExportResult` (`meta() -> &ResponseMeta`), `PingResult` | `ExecResult`, `InsertResult`, `ExportResult` (`meta() -> ResponseMeta`), `PingResult` | `int` / `long` update counts & streams |
| Typed Errors | `*Exception` subclasses (`AuthenticationException`, `PermissionException`, `TransactionConflictException`, `ConstraintViolationException`, `RateLimitException`, `ClusterFailoverException`, `SqlException`, `CoordinatorException`, `ConnectionException`, `ClientException`) | `*Error` subclasses (`AuthenticationError`, `PermissionError`, `TransactionConflictError`, `ConstraintViolationError`, `RateLimitError`, `ClusterFailoverError`, `SqlError`, `CoordinatorError`, `ConnectionError`, `ClientError`) | `*ServerError` with `Subtype()` + typed wrappers/sentinels (`errors.As` / `IsAuthenticationError`, `IsPermissionError`, `IsTransactionConflictError`, `IsConstraintViolationError`, `IsRateLimitError`, `IsClusterFailoverError`, `IsSQLError`, `*ConnectionError`, `*ClientError`) | `Error` enum / `ServerError::subtype()` (`ErrorSubtype::Authentication`, `Permission`, `TransactionConflict`, `ConstraintViolation`, `RateLimit`, `ClusterFailover`, `Sql`, `Coordinator`) + `Connection`, `Client` | `CoordinatorError`, `ServerError`, `AuthenticationError`, `PermissionError`, `TransactionConflictError`, `ConstraintViolationError`, `RateLimitError`, `ClusterFailoverError`, `SqlError`, `ConnectionError`, `ClientError` | `SQLException` with `getErrorCode()` + SQLState mapping |
| Hooks | `Hooks` (`onBeforeRequest`, `onAfterResponse`, `onError`) | `ClientHooks` (`onBeforeRequest`, `onAfterResponse`, `onError`) | `Hooks` struct (`OnBeforeRequest`, `OnAfterResponse`, `OnError`) | `Hooks` trait/struct (`on_before_request`, `on_after_response`, `on_error`) | `Hooks` (`on_before_request`, `on_after_response`, `on_error`) | Standard JDBC / `Transport` wrapper |
| SQL Composition (§5.4) | `CoordinatorDB\SqlFragment` + `Sql::fragment/ident/list/raw/value/join/and/or/where/empty` | `` sql`...` `` + `sql.ident/list/raw/value/join/and/or/where/empty` + `SqlFragment` | `SQLFragment` + `SQL`/`SQLIdent`/`SQLRaw`/`SQLValue`/`SQLList`/`SQLListSlice`/`SQLJoin`/`SQLAnd`/`SQLOr`/`SQLWhere` + `SQLBuilder` | `SqlFragment` (`Deref<Target = str>` / `AsRef<str>`) + `SqlBuilder` | `SqlFragment` + `Sql.fragment/ident/list/raw/value/join/and_/or_/where/empty` | `PreparedStatement` + `quoteIdentifier` |
