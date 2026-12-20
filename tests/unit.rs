//! Unit tests covering HTTP transport guarantees, redirect blocking, safe retries,
//! mid-stream error propagation, session active-stream guard & teardown, Tx commit/rollback safety,
//! cluster failover, custom CA + mTLS HTTPS, lossless binary TSV, and strict Decimal validation.

use std::collections::BTreeMap;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use coordinatordb::tsv::{decode_cell, parse_data_line, ByteStream, TsvLineReader};
use coordinatordb::{
    BatchOptions, BoxFuture, Client, ColumnType, Decimal, Error, ErrorCode, InsertRequest,
    IsolationLevel, Options, QueryOptions, RetryPolicy, SessionOptions, TlsConfig, Transport,
    TransportRequest, TransportResponse, TxOptions, Value,
};
use futures_core::Stream;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

async fn spawn_raw_http_server<F, Fut>(handler: F) -> (String, tokio::task::JoinHandle<()>)
where
    F: Fn(String, tokio::net::TcpStream) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let handler = Arc::new(handler);
    let task = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let h = Arc::clone(&handler);
            tokio::spawn(async move {
                let mut buf = vec![0u8; 8192];
                let n = stream.read(&mut buf).await.unwrap_or(0);
                if n == 0 {
                    return;
                }
                let req = String::from_utf8_lossy(&buf[..n]).into_owned();
                h(req, stream).await;
            });
        }
    });
    (addr, task)
}

#[tokio::test]
async fn rejects_http_redirects() {
    let (addr, server) = spawn_raw_http_server(|_req, mut sock| async move {
        let resp = "HTTP/1.1 302 Found\r\nLocation: http://127.0.0.1/other\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
        let _ = sock.write_all(resp.as_bytes()).await;
    })
    .await;

    let client = Client::open(Options::new(addr)).unwrap();
    let err = client.ping().await.unwrap_err();
    assert!(
        matches!(err, Error::Protocol(ref m) if m.contains("302")),
        "expected redirect protocol error, got {err:?}"
    );
    server.abort();
}

#[tokio::test]
async fn retries_only_safe_read_only_get_and_never_mutating_post() {
    let attempts = Arc::new(AtomicUsize::new(0));
    let attempts_srv = Arc::clone(&attempts);
    let (addr, server) = spawn_raw_http_server(move |req, mut sock| {
        let attempts = Arc::clone(&attempts_srv);
        async move {
            let n = attempts.fetch_add(1, Ordering::SeqCst);
            if req.starts_with("GET ") && n < 2 {
                let body = "CoordinatorDB::Exception [code=6003 name=TOO_MANY_QUERIES]: busy";
                let resp = format!(
                    "HTTP/1.1 503 Service Unavailable\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = sock.write_all(resp.as_bytes()).await;
                return;
            }
            if req.starts_with("POST ") {
                let body = "CoordinatorDB::Exception [code=6003 name=TOO_MANY_QUERIES]: busy";
                let resp = format!(
                    "HTTP/1.1 503 Service Unavailable\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = sock.write_all(resp.as_bytes()).await;
                return;
            }
            let body = "x\nUInt64\n42\n";
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/tab-separated-values; charset=UTF-8; header=present\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = sock.write_all(resp.as_bytes()).await;
        }
    })
    .await;

    let mut opts = Options::new(addr);
    opts.retry = RetryPolicy {
        max_retries: 3,
        base_delay: Duration::from_millis(5),
        max_delay: Duration::from_millis(20),
    };
    let client = Client::open(opts).unwrap();

    let v: u64 = client
        .query_scalar_with("SELECT 42", QueryOptions::default().read_only(true))
        .await
        .unwrap();
    assert_eq!(v, 42);
    assert_eq!(attempts.load(Ordering::SeqCst), 3);

    // Mutating POST must NEVER be retried automatically.
    attempts.store(0, Ordering::SeqCst);
    let err = client.exec("INSERT INTO t VALUES (1)").await.unwrap_err();
    assert!(err.is_code(ErrorCode::TOO_MANY_QUERIES));
    assert_eq!(attempts.load(Ordering::SeqCst), 1);

    server.abort();
}

#[tokio::test]
async fn exec_propagates_mid_stream_http_200_error() {
    let (addr, server) = spawn_raw_http_server(|_req, mut sock| async move {
        // Send HTTP 200 with Transfer-Encoding: chunked and abort mid-stream without 0\r\n\r\n!
        let partial = "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n";
        let _ = sock.write_all(partial.as_bytes()).await;
        let _ = sock.shutdown().await;
    })
    .await;

    let client = Client::open(Options::new(addr)).unwrap();
    let err = client.exec("SELECT 1").await.unwrap_err();
    assert!(
        matches!(
            err,
            Error::Connection {
                pre_connect: false,
                ..
            }
        ),
        "expected mid-stream connection error, got {err:?}"
    );
    server.abort();
}

#[tokio::test]
async fn session_enforces_active_stream_guard_and_closes_cursor_before_session_close() {
    let seen_close_headers = Arc::new(Mutex::new(Vec::<String>::new()));
    let seen_hdrs = Arc::clone(&seen_close_headers);
    let (addr, server) = spawn_raw_http_server(move |req, mut sock| {
        let seen_hdrs = Arc::clone(&seen_hdrs);
        async move {
            if req.contains("session_close=1") {
                seen_hdrs.lock().unwrap().push(req);
                let resp = "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
                let _ = sock.write_all(resp.as_bytes()).await;
                return;
            }
            let body = "id\nUInt64\n1\n2\n";
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/tab-separated-values; charset=UTF-8; header=present\r\nX-CoordinatorDB-In-Transaction: 0\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = sock.write_all(resp.as_bytes()).await;
        }
    })
    .await;

    let client = Client::open(Options::new(addr)).unwrap();
    let mut sess_headers = BTreeMap::new();
    sess_headers.insert("X-Tenant".to_string(), "acme-corp".to_string());
    let sess = client
        .new_session(SessionOptions {
            headers: sess_headers,
            ..SessionOptions::default()
        })
        .unwrap();

    let rows = sess.query("SELECT 1").await.unwrap();
    // Concurrent statement while Rows is open MUST fail with SessionBusy.
    let busy = sess.exec("SELECT 2").await.unwrap_err();
    assert!(matches!(busy, Error::SessionBusy));

    // Calling sess.close() while `rows` is still alive must abort active stream & forward session headers!
    sess.close().await.unwrap();
    let close_reqs = seen_close_headers.lock().unwrap();
    assert_eq!(close_reqs.len(), 1);
    assert!(
        close_reqs[0]
            .to_ascii_lowercase()
            .contains("x-tenant: acme-corp"),
        "expected X-Tenant header forwarded on session_close=1, got: {}",
        close_reqs[0]
    );
    drop(rows);
    server.abort();
}

#[derive(Debug)]
struct MockTxTransport {
    fail_commit_once: AtomicUsize,
    sqls: Mutex<Vec<String>>,
}

impl Transport for MockTxTransport {
    fn ping(&self, _timeout: Option<Duration>) -> BoxFuture<'_, coordinatordb::Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn execute(
        &self,
        req: TransportRequest,
    ) -> BoxFuture<'_, coordinatordb::Result<TransportResponse>> {
        let sql = req.sql.clone();
        self.sqls.lock().unwrap().push(sql.clone());
        let fail_commit =
            sql == "COMMIT" && self.fail_commit_once.fetch_sub(1, Ordering::SeqCst) > 0;
        Box::pin(async move {
            if fail_commit {
                return Err(Error::Server(coordinatordb::parse_server_error(
                    409,
                    "CoordinatorDB::Exception [code=1110 name=TRANSACTION_CONFLICT]: conflict",
                    Some(true),
                )));
            }
            let in_tx = match sql.as_str() {
                "BEGIN" | "BEGIN READ ONLY" => Some(true),
                "COMMIT" | "ROLLBACK" => Some(false),
                _ => Some(true),
            };
            let empty: ByteStream = Box::pin(EmptyStream);
            Ok(TransportResponse {
                status: 200,
                content_type: "text/plain".to_string(),
                in_transaction: in_tx,
                body: empty,
            })
        })
    }

    fn insert(&self, _req: InsertRequest) -> BoxFuture<'_, coordinatordb::Result<Option<bool>>> {
        Box::pin(async { Ok(Some(true)) })
    }

    fn close_session(
        &self,
        _session_id: String,
        _headers: BTreeMap<String, String>,
        _timeout: Option<Duration>,
    ) -> BoxFuture<'_, coordinatordb::Result<()>> {
        Box::pin(async { Ok(()) })
    }
}

struct EmptyStream;
impl Stream for EmptyStream {
    type Item = coordinatordb::Result<Bytes>;
    fn poll_next(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Poll::Ready(None)
    }
}

#[tokio::test]
async fn tx_commit_failure_rolls_back_and_retries_conflict_on_borrowed_session() {
    let mock = Arc::new(MockTxTransport {
        fail_commit_once: AtomicUsize::new(1),
        sqls: Mutex::new(Vec::new()),
    });
    let client = Client::with_transport(Options::default(), mock.clone()).unwrap();
    let sess = client.new_session(SessionOptions::default()).unwrap();

    // Unsupported isolation levels must be rejected explicitly.
    for bad in [
        IsolationLevel::ReadUncommitted,
        IsolationLevel::ReadCommitted,
        IsolationLevel::Serializable,
    ] {
        let err = sess
            .begin_tx(TxOptions {
                isolation: bad,
                ..TxOptions::default()
            })
            .await
            .unwrap_err();
        assert!(matches!(err, Error::UnsupportedIsolation(_)));
    }

    // Empty savepoint names must be rejected.
    let tx_check = sess.begin_tx(TxOptions::default()).await.unwrap();
    assert!(matches!(
        tx_check.savepoint("   ").await.unwrap_err(),
        Error::InvalidSavepoint(_)
    ));
    tx_check.rollback().await.unwrap();
    mock.sqls.lock().unwrap().clear();

    // On borrowed session, failed COMMIT with TRANSACTION_CONFLICT rolls back then retries cleanly!
    let opts = TxOptions {
        max_retries: 2,
        retry_base_delay: Duration::from_millis(1),
        retry_max_delay: Duration::from_millis(5),
        ..TxOptions::default()
    };
    let tries = Arc::new(AtomicUsize::new(0));
    let tries_cb = Arc::clone(&tries);
    sess.tx(opts, move |tx| {
        let tries_cb = Arc::clone(&tries_cb);
        async move {
            tries_cb.fetch_add(1, Ordering::SeqCst);
            tx.exec("INSERT INTO t VALUES (1)").await
        }
    })
    .await
    .unwrap();

    assert_eq!(tries.load(Ordering::SeqCst), 2);
    let history = mock.sqls.lock().unwrap().clone();
    assert_eq!(
        history,
        vec![
            "BEGIN",
            "INSERT INTO t VALUES (1)",
            "COMMIT",
            "ROLLBACK",
            "BEGIN",
            "INSERT INTO t VALUES (1)",
            "COMMIT"
        ]
    );
}

#[tokio::test]
async fn custom_ca_and_mtls_https_handshake_works() {
    use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, Issuer, KeyPair};
    use rustls::pki_types::{CertificateDer, PrivateKeyDer};
    use tokio_rustls::TlsAcceptor;

    // Generate self-signed CA
    let mut ca_params = CertificateParams::default();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca_params
        .distinguished_name
        .push(DnType::CommonName, "CoordinatorDB Test CA");
    let ca_key = KeyPair::generate().unwrap();
    let ca_cert = ca_params.self_signed(&ca_key).unwrap();
    let ca_issuer = Issuer::new(ca_params, &ca_key);

    // Generate server cert for 127.0.0.1
    let server_params = CertificateParams::new(vec!["127.0.0.1".to_string()]).unwrap();
    let server_key = KeyPair::generate().unwrap();
    let server_cert = server_params.signed_by(&server_key, &ca_issuer).unwrap();

    // Generate client mTLS cert
    let client_params = CertificateParams::new(vec!["client.local".to_string()]).unwrap();
    let client_key = KeyPair::generate().unwrap();
    let client_cert = client_params.signed_by(&client_key, &ca_issuer).unwrap();

    let mut client_roots = rustls::RootCertStore::empty();
    client_roots.add(ca_cert.der().clone()).unwrap();
    #[allow(deprecated)]
    let crypto_provider = Arc::new(rustls::crypto::ring::default_provider());
    let client_verifier = rustls::server::WebPkiClientVerifier::builder_with_provider(
        Arc::new(client_roots),
        Arc::clone(&crypto_provider),
    )
    .build()
    .unwrap();

    let server_tls_cfg = rustls::ServerConfig::builder_with_provider(crypto_provider)
        .with_protocol_versions(&[&rustls::version::TLS13, &rustls::version::TLS12])
        .unwrap()
        .with_client_cert_verifier(client_verifier)
        .with_single_cert(
            vec![CertificateDer::from(server_cert.der().to_vec())],
            PrivateKeyDer::try_from(server_key.serialize_der()).unwrap(),
        )
        .unwrap();

    let acceptor = TlsAcceptor::from(Arc::new(server_tls_cfg));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();

    let srv = tokio::spawn(async move {
        if let Ok((tcp, _)) = listener.accept().await {
            if let Ok(mut tls) = acceptor.accept(tcp).await {
                let mut buf = [0u8; 4096];
                let _ = tls.read(&mut buf).await;
                let resp = "HTTP/1.1 200 OK\r\nContent-Length: 3\r\nConnection: close\r\n\r\nok\n";
                let _ = tls.write_all(resp.as_bytes()).await;
                let _ = tls.shutdown().await;
            }
        }
    });

    let mut opts = Options::new(addr);
    opts.tls = TlsConfig {
        enabled: true,
        verify: true,
        ca_pem: Some(ca_cert.pem().into_bytes()),
        cert_pem: Some(client_cert.pem().into_bytes()),
        key_pem: Some(client_key.serialize_pem().into_bytes()),
        ..TlsConfig::default()
    };

    let client = Client::open(opts).unwrap();
    client.ping().await.unwrap();
    srv.abort();
}

#[tokio::test]
async fn tsv_reader_preserves_binary_bytes_and_bare_cr_and_rejects_truncation() {
    struct OnceStream(Option<Bytes>);
    impl Stream for OnceStream {
        type Item = coordinatordb::Result<Bytes>;
        fn poll_next(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            Poll::Ready(self.0.take().map(Ok))
        }
    }

    // Raw binary payload with 0xFF, 0xFE, escaped NUL \0, and bare \r inside field!
    let mut payload = Vec::new();
    payload.extend_from_slice(b"42\t");
    payload.extend_from_slice(&[0xff, 0xfe, b'\r', b'x']);
    payload.extend_from_slice(b"\\0\r\n");

    let mut reader = TsvLineReader::new(Box::pin(OnceStream(Some(Bytes::from(payload)))));
    let line = reader.read_line().await.unwrap().unwrap();
    let cols = vec![
        ColumnType::parse("id", "Int64"),
        ColumnType::parse("bin", "String"),
    ];
    let cells = parse_data_line(&line, &cols).unwrap();
    assert_eq!(cells[0].as_deref(), Some(&b"42"[..]));
    assert_eq!(
        cells[1].as_deref(),
        Some(&[0xff, 0xfe, b'\r', b'x', 0x00][..])
    );
    assert!(reader.read_line().await.unwrap().is_none());

    // Truncated row must return Protocol error (never silently null-pad).
    let trunc = parse_data_line(b"42", &cols).unwrap_err();
    assert!(matches!(trunc, Error::Protocol(_)));

    // Lossless binary inside Array(String) with raw_strings: true
    let arr_col = ColumnType::parse("a", "Array(String)");
    let mut arr_bytes = Vec::new();
    arr_bytes.extend_from_slice(b"['");
    arr_bytes.extend_from_slice(&[0xff, 0x00, 0xfe]);
    arr_bytes.extend_from_slice(b"']");
    let decoded = decode_cell(Some(&arr_bytes), &arr_col, true).unwrap();
    assert_eq!(
        decoded,
        Value::Array(vec![Value::Bytes(vec![0xff, 0x00, 0xfe])])
    );
}

#[test]
fn decimal_rejects_scientific_notation_and_fractions() {
    assert!(Decimal::parse("19.99").is_ok());
    assert!(Decimal::parse("-12345678901234567890123456.1234567891").is_ok());
    assert!(Decimal::parse("1/3").is_err());
    assert!(Decimal::parse("1e-20").is_err());
    assert!(Decimal::parse("1E+5").is_err());
    assert!(Decimal::parse("NaN").is_err());
}

#[tokio::test]
async fn batch_validates_first_row_before_opening_http_stream() {
    let hits = Arc::new(AtomicUsize::new(0));
    let hits_srv = Arc::clone(&hits);
    let (addr, server) = spawn_raw_http_server(move |_req, mut sock| {
        let hits = Arc::clone(&hits_srv);
        async move {
            hits.fetch_add(1, Ordering::SeqCst);
            let _ = sock
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                .await;
        }
    })
    .await;

    let client = Client::open(Options::new(addr)).unwrap();
    let mut batch = client
        .prepare_batch("INSERT INTO t (a, b)", BatchOptions::default())
        .unwrap();
    // Wrong column count -> fails BEFORE touching the network!
    let err = batch.append(&[Value::Int(1)]).await.unwrap_err();
    assert!(matches!(err, Error::InvalidConfig(_)));
    assert_eq!(hits.load(Ordering::SeqCst), 0);
    batch.abort().await;
    server.abort();
}

#[test]
fn sql_lexer_handles_qualified_format_table_trailing_line_comments_and_negative_dates() {
    use coordinatordb::sql::{
        has_trailing_format_clause, parse_use_database, prepare_for_tsv_with_types,
    };
    use coordinatordb::CoordinatorDate;

    // Qualified table named `format` with alias `t` must NOT look like `FORMAT t`
    assert!(!has_trailing_format_clause("SELECT * FROM my_db.format t"));
    assert_eq!(
        prepare_for_tsv_with_types("SELECT * FROM my_db.format t"),
        "SELECT * FROM my_db.format t\nFORMAT tsv_with_column_names_and_types"
    );

    // Trailing semicolon followed by line comment must strip BOTH comment and semicolon
    assert_eq!(
        prepare_for_tsv_with_types("SELECT 1; -- trailing comment"),
        "SELECT 1\nFORMAT tsv_with_column_names_and_types"
    );
    assert_eq!(
        prepare_for_tsv_with_types("SELECT 1; #! shebang tail"),
        "SELECT 1\nFORMAT tsv_with_column_names_and_types"
    );

    // `USE` with `#!` comment works; hyphenated unquoted `USE a-b` is rejected
    assert_eq!(
        parse_use_database("USE #! comment\n analytics").as_deref(),
        Some("analytics")
    );
    assert_eq!(parse_use_database("USE a-b"), None);

    // Negative calendar year round-trip
    let neg_date = CoordinatorDate::parse("-0001-01-05").unwrap();
    assert_eq!(neg_date.year, -1);
    assert_eq!(neg_date.to_string(), "-0001-01-05");
}

#[tokio::test]
async fn ping_and_streaming_query_enforce_deadline_on_stalled_response_body() {
    let (addr, server) = spawn_raw_http_server(|_req, mut sock| async move {
        // Send 200 OK headers with Content-Length: 100 and then stall forever!
        let hdr = "HTTP/1.1 200 OK\r\nContent-Type: text/tab-separated-values; charset=UTF-8; header=present\r\nContent-Length: 100\r\n\r\ncol\nUInt64\n";
        let _ = sock.write_all(hdr.as_bytes()).await;
        tokio::time::sleep(Duration::from_secs(30)).await;
    })
    .await;

    let mut opts = Options::new(addr);
    opts.query_timeout = Some(Duration::from_millis(80));
    let client = Client::open(opts).unwrap();

    let ping_err = client
        .ping_with_timeout(Some(Duration::from_millis(80)))
        .await
        .unwrap_err();
    assert!(
        matches!(ping_err, Error::Timeout(_)),
        "expected Timeout on stalled ping body, got {ping_err:?}"
    );

    let exec_err = client.exec("SELECT 1").await.unwrap_err();
    assert!(
        matches!(exec_err, Error::Timeout(_)),
        "expected Timeout on stalled exec body, got {exec_err:?}"
    );
    server.abort();
}

#[tokio::test]
async fn session_close_aborts_open_batch_and_updates_in_tx_on_batch_error() {
    let close_seen = Arc::new(AtomicUsize::new(0));
    let close_srv = Arc::clone(&close_seen);
    let (addr, server) = spawn_raw_http_server(move |req, mut sock| {
        let close_srv = Arc::clone(&close_srv);
        async move {
            if req.contains("session_close=1") {
                close_srv.fetch_add(1, Ordering::SeqCst);
                let _ = sock
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                    .await;
                return;
            }
            if req.contains("BEGIN") {
                let _ = sock
                    .write_all(b"HTTP/1.1 200 OK\r\nX-CoordinatorDB-In-Transaction: 1\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                    .await;
                return;
            }
            if req.contains("fail_tbl") {
                let body = "CoordinatorDB::Exception [code=1002 name=UNKNOWN_TABLE]: missing";
                let resp = format!(
                    "HTTP/1.1 400 Bad Request\r\nX-CoordinatorDB-In-Transaction: 0\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = sock.write_all(resp.as_bytes()).await;
                return;
            }
            // Hold open streaming batch request until aborted by session.close()
            tokio::time::sleep(Duration::from_secs(30)).await;
        }
    })
    .await;

    let client = Client::open(Options::new(addr)).unwrap();

    // 1. Batch error must update session.in_transaction() from server header (1 -> 0)
    let sess1 = client.new_session(SessionOptions::default()).unwrap();
    sess1.exec("BEGIN").await.unwrap();
    assert!(sess1.in_transaction());
    let mut b1 = sess1
        .prepare_batch("INSERT INTO fail_tbl (id)", BatchOptions::default())
        .unwrap();
    b1.append(&[Value::Uint(1)]).await.unwrap();
    let err = b1.send().await.unwrap_err();
    assert!(err.is_code(ErrorCode::UNKNOWN_TABLE));
    assert!(!sess1.in_transaction());
    sess1.close().await.unwrap();

    // 2. Session::close() while an active Batch is open must abort the batch and send session_close=1
    let sess2 = client.new_session(SessionOptions::default()).unwrap();
    sess2.exec("BEGIN").await.unwrap();
    let mut b2 = sess2
        .prepare_batch("INSERT INTO slow_tbl (id)", BatchOptions::default())
        .unwrap();
    b2.append(&[Value::Uint(1)]).await.unwrap();
    assert!(matches!(
        sess2.exec("SELECT 1").await.unwrap_err(),
        Error::SessionBusy
    ));
    sess2.close().await.unwrap();
    assert_eq!(close_seen.load(Ordering::SeqCst), 2);
    drop(b2);
    server.abort();
}
