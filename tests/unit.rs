//! Unit tests covering HTTP transport guarantees, redirect blocking, safe retries,
//! mid-stream error propagation, session active-stream guard & teardown, Tx commit/rollback safety,
//! cluster failover, custom CA + mTLS HTTPS, lossless binary TSV, strict Decimal validation,
//! and all Variant 3 v2 features (immutable scoped clones including `with_raw_strings`, shared
//! pool non-owning close + `is_closed`, unified `Executor` trait across `Client`/`Session`/`Tx`,
//! `QueryResult` collectors, `ResponseMeta`, identifier quoting, scoped sessions/transactions/
//! savepoints, typed error helpers, and observability `Hooks`).

use std::collections::BTreeMap;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant, UNIX_EPOCH};

use bytes::Bytes;
use coordinatordb::tsv::{decode_cell, parse_data_line, ByteStream, TsvLineReader};
use coordinatordb::{
    parse_retry_after, parse_server_error, BatchOptions, BoxFuture, Client, ColumnType, Decimal,
    Error, ErrorCode, Executor, Format, FromRow, Hooks, InsertData, InsertOptions, InsertRequest,
    IsolationLevel, Options, PingResult, RequestOptions, RetryPolicy, Row, ServerErrorKind,
    SessionOptions, SettingValue, TlsConfig, Transport, TransportInsertResponse, TransportRequest,
    TransportResponse, TxOptions, Value, DEFAULT_FAILOVER_COOLDOWN,
};
#[cfg(feature = "serde")]
use coordinatordb::{CoordinatorDate, CoordinatorDateTime, CoordinatorTime, Uuid};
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

    let client = Client::from_options(Options::new(addr)).unwrap();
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
    let client = Client::from_options(opts).unwrap();

    let v: u64 = client
        .with_read_only(true)
        .query("SELECT 42")
        .await
        .unwrap()
        .scalar()
        .await
        .unwrap();
    assert_eq!(v, 42);
    assert_eq!(attempts.load(Ordering::SeqCst), 3);

    // Mutating POST must NEVER be retried automatically.
    attempts.store(0, Ordering::SeqCst);
    let err = client.exec("INSERT INTO t VALUES (1)").await.unwrap_err();
    assert!(err.is_code(ErrorCode::TOO_MANY_QUERIES));
    assert!(err.is_rate_limit());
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

    let client = Client::from_options(Options::new(addr)).unwrap();
    let err = client.exec("SELECT 1").await.unwrap_err();
    assert!(
        matches!(
            err,
            Error::Connection {
                dial_failed: false,
                ..
            }
        ),
        "expected mid-stream connection error, got {err:?}"
    );
    assert!(err.is_connection());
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

    let client = Client::from_options(Options::new(addr)).unwrap();
    let sess = client
        .open_session(SessionOptions::default().with_header("X-Tenant", "acme-corp"))
        .unwrap();

    let rows = sess.query("SELECT 1").await.unwrap();
    // Concurrent statement while QueryResult is open MUST fail with SessionBusy.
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
    close_calls: AtomicUsize,
}

impl Transport for MockTxTransport {
    fn ping(&self, _timeout: Option<Duration>) -> BoxFuture<'_, coordinatordb::Result<PingResult>> {
        Box::pin(async {
            Ok(PingResult {
                ok: true,
                message: "Ok.".to_string(),
                latency: Duration::ZERO,
                endpoint: "http://mock".to_string(),
            })
        })
    }

    fn execute(
        &self,
        req: TransportRequest,
    ) -> BoxFuture<'_, coordinatordb::Result<TransportResponse>> {
        let sql = req.sql.clone();
        self.sqls.lock().unwrap().push(sql.clone());
        let fail_commit = sql == "COMMIT"
            && loop {
                let cur = self.fail_commit_once.load(Ordering::SeqCst);
                if cur == 0 {
                    break false;
                }
                if self
                    .fail_commit_once
                    .compare_exchange(cur, cur - 1, Ordering::SeqCst, Ordering::SeqCst)
                    .is_ok()
                {
                    break true;
                }
            };
        Box::pin(async move {
            if fail_commit {
                return Err(Error::Server(parse_server_error(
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
                endpoint: "http://mock".to_string(),
                in_transaction: in_tx,
                query_id: req.query_id,
                body: empty,
            })
        })
    }

    fn insert(
        &self,
        req: InsertRequest,
    ) -> BoxFuture<'_, coordinatordb::Result<TransportInsertResponse>> {
        Box::pin(async move {
            Ok(TransportInsertResponse {
                status: 200,
                endpoint: "http://mock".to_string(),
                in_transaction: Some(true),
                query_id: req.query_id,
            })
        })
    }

    fn close_session(
        &self,
        _session_id: String,
        _headers: BTreeMap<String, String>,
        _timeout: Option<Duration>,
    ) -> BoxFuture<'_, coordinatordb::Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn close(&self) -> BoxFuture<'_, coordinatordb::Result<()>> {
        self.close_calls.fetch_add(1, Ordering::SeqCst);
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

struct OnceStream(Option<Bytes>);
impl Stream for OnceStream {
    type Item = coordinatordb::Result<Bytes>;
    fn poll_next(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Poll::Ready(self.0.take().map(Ok))
    }
}

#[tokio::test]
async fn tx_commit_failure_rolls_back_and_retries_conflict_on_borrowed_session() {
    let mock = Arc::new(MockTxTransport {
        fail_commit_once: AtomicUsize::new(1),
        sqls: Mutex::new(Vec::new()),
        close_calls: AtomicUsize::new(0),
    });
    let client = Client::with_transport(Options::default(), mock.clone()).unwrap();
    let sess = client.open_session(SessionOptions::default()).unwrap();

    // Unsupported isolation levels must be rejected explicitly.
    for bad in [
        IsolationLevel::ReadUncommitted,
        IsolationLevel::ReadCommitted,
        IsolationLevel::Serializable,
    ] {
        let err = sess
            .begin_transaction(TxOptions::default().with_isolation(bad))
            .await
            .unwrap_err();
        assert!(matches!(err, Error::UnsupportedIsolation(_)));
    }

    // Empty savepoint names must be rejected.
    let tx_check = sess.begin_transaction(TxOptions::default()).await.unwrap();
    assert!(tx_check.in_transaction());
    assert_eq!(tx_check.session_id(), sess.id());
    assert!(matches!(
        tx_check.savepoint("   ").await.unwrap_err(),
        Error::InvalidSavepoint(_)
    ));
    tx_check.rollback().await.unwrap();
    assert!(!tx_check.in_transaction());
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
    sess.transaction(opts, move |tx| {
        let tries_cb = Arc::clone(&tries_cb);
        async move {
            tries_cb.fetch_add(1, Ordering::SeqCst);
            tx.exec("INSERT INTO t VALUES (1)").await?;
            Ok(())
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
async fn scoped_savepoint_releases_on_ok_and_rolls_back_on_error() {
    let mock = Arc::new(MockTxTransport {
        fail_commit_once: AtomicUsize::new(0),
        sqls: Mutex::new(Vec::new()),
        close_calls: AtomicUsize::new(0),
    });
    let client = Client::with_transport(Options::default(), mock.clone()).unwrap();

    // 1. Success path -> SAVEPOINT, statement, RELEASE SAVEPOINT
    client
        .transaction(TxOptions::default(), |tx| async move {
            let val = tx
                .with_savepoint("sp_ok", |tx| async move {
                    tx.exec("INSERT INTO t VALUES (1)").await?;
                    Ok(42u64)
                })
                .await?;
            assert_eq!(val, 42);
            Ok(())
        })
        .await
        .unwrap();

    assert_eq!(
        *mock.sqls.lock().unwrap(),
        vec![
            "BEGIN",
            "SAVEPOINT \"sp_ok\"",
            "INSERT INTO t VALUES (1)",
            "RELEASE SAVEPOINT \"sp_ok\"",
            "COMMIT",
        ]
    );
    mock.sqls.lock().unwrap().clear();

    // 2. Error path -> SAVEPOINT, statement, ROLLBACK TO SAVEPOINT, outer tx still commits if handled!
    client
        .transaction(TxOptions::default(), |tx| async move {
            let sp_res: coordinatordb::Result<()> = tx
                .with_savepoint("sp\"bad", |tx| async move {
                    tx.exec("INSERT INTO t VALUES (2)").await?;
                    Err(Error::Protocol("boom".to_string()))
                })
                .await;
            assert!(sp_res.is_err());
            Ok(())
        })
        .await
        .unwrap();

    assert_eq!(
        *mock.sqls.lock().unwrap(),
        vec![
            "BEGIN",
            "SAVEPOINT \"sp\"\"bad\"",
            "INSERT INTO t VALUES (2)",
            "ROLLBACK TO SAVEPOINT \"sp\"\"bad\"",
            "COMMIT",
        ]
    );
}

#[tokio::test]
async fn custom_ca_and_mtls_https_handshake_works() {
    use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, Issuer, KeyPair};
    use rustls::pki_types::{CertificateDer, PrivateKeyDer};
    use tokio_rustls::TlsAcceptor;

    let mut ca_params = CertificateParams::default();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca_params
        .distinguished_name
        .push(DnType::CommonName, "CoordinatorDB Test CA");
    let ca_key = KeyPair::generate().unwrap();
    let ca_cert = ca_params.self_signed(&ca_key).unwrap();
    let ca_issuer = Issuer::new(ca_params, &ca_key);

    let server_params = CertificateParams::new(vec!["127.0.0.1".to_string()]).unwrap();
    let server_key = KeyPair::generate().unwrap();
    let server_cert = server_params.signed_by(&server_key, &ca_issuer).unwrap();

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

    let mut opts = Options::new(addr.clone());
    opts.tls = TlsConfig {
        enabled: true,
        verify: true,
        ca_pem: Some(ca_cert.pem().into_bytes()),
        cert_pem: Some(client_cert.pem().into_bytes()),
        key_pem: Some(client_key.serialize_pem().into_bytes()),
        ..TlsConfig::default()
    };

    let client = Client::from_options(opts).unwrap();
    let res = client.ping().await.unwrap();
    assert!(res.ok);
    assert_eq!(res.message, "ok");
    assert_eq!(res.endpoint, format!("https://{addr}"));
    srv.abort();
}

#[tokio::test]
async fn tsv_reader_preserves_binary_bytes_and_bare_cr_and_rejects_truncation() {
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

    let trunc = parse_data_line(b"42", &cols).unwrap_err();
    assert!(matches!(trunc, Error::Protocol(_)));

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

    let client = Client::from_options(Options::new(addr)).unwrap();
    let mut batch = client
        .batch("INSERT INTO t (a, b)", BatchOptions::default())
        .unwrap();
    // Wrong column count -> fails BEFORE touching the network!
    let err = batch.append(&[Value::Int(1)]).await.unwrap_err();
    assert!(matches!(err, Error::InvalidConfig(_)));
    assert_eq!(hits.load(Ordering::SeqCst), 0);
    assert_eq!(batch.rows_sent(), 0);
    batch.abort().await;
    server.abort();
}

#[test]
fn sql_lexer_handles_qualified_format_table_trailing_line_comments_and_negative_dates() {
    use coordinatordb::sql::{
        has_trailing_format_clause, parse_use_database, prepare_for_tsv_with_types,
    };
    use coordinatordb::CoordinatorDate;

    assert!(!has_trailing_format_clause("SELECT * FROM my_db.format t"));
    assert_eq!(
        prepare_for_tsv_with_types("SELECT * FROM my_db.format t"),
        "SELECT * FROM my_db.format t\nFORMAT tsv_with_column_names_and_types"
    );
    assert_eq!(
        prepare_for_tsv_with_types("SELECT 1; -- trailing comment"),
        "SELECT 1\nFORMAT tsv_with_column_names_and_types"
    );
    assert_eq!(
        prepare_for_tsv_with_types("SELECT 1; #! shebang tail"),
        "SELECT 1\nFORMAT tsv_with_column_names_and_types"
    );
    assert_eq!(
        parse_use_database("USE #! comment\n analytics").as_deref(),
        Some("analytics")
    );
    assert_eq!(parse_use_database("USE a-b"), None);

    let neg_date = CoordinatorDate::parse("-0001-01-05").unwrap();
    assert_eq!(neg_date.year, -1);
    assert_eq!(neg_date.to_string(), "-0001-01-05");
}

#[tokio::test]
async fn ping_and_streaming_query_enforce_deadline_on_stalled_response_body() {
    let (addr, server) = spawn_raw_http_server(|_req, mut sock| async move {
        let hdr = "HTTP/1.1 200 OK\r\nContent-Type: text/tab-separated-values; charset=UTF-8; header=present\r\nContent-Length: 100\r\n\r\ncol\nUInt64\n";
        let _ = sock.write_all(hdr.as_bytes()).await;
        tokio::time::sleep(Duration::from_secs(30)).await;
    })
    .await;

    let client = Client::from_options(Options::new(addr))
        .unwrap()
        .with_timeout(Duration::from_millis(80));

    let ping_err = client.ping().await.unwrap_err();
    assert!(
        ping_err.is_timed_out(),
        "expected timeout on stalled ping body, got {ping_err:?}"
    );

    let exec_err = client.exec("SELECT 1").await.unwrap_err();
    assert!(
        exec_err.is_timed_out(),
        "expected timeout on stalled exec body, got {exec_err:?}"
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
            tokio::time::sleep(Duration::from_secs(30)).await;
        }
    })
    .await;

    let client = Client::from_options(Options::new(addr)).unwrap();

    // 1. Batch error must update session.in_transaction() from server header (1 -> 0)
    let sess1 = client.open_session(SessionOptions::default()).unwrap();
    sess1.exec("BEGIN").await.unwrap();
    assert!(sess1.in_transaction());
    let mut b1 = sess1
        .batch("INSERT INTO fail_tbl (id)", BatchOptions::default())
        .unwrap();
    b1.append(&[Value::Uint(1)]).await.unwrap();
    let err = b1.send().await.unwrap_err();
    assert!(err.is_code(ErrorCode::UNKNOWN_TABLE));
    assert!(err.is_sql());
    assert!(!sess1.in_transaction());
    sess1.close().await.unwrap();

    // 2. Session::close() while an active Batch is open must abort the batch and send session_close=1
    let sess2 = client.open_session(SessionOptions::default()).unwrap();
    sess2.exec("BEGIN").await.unwrap();
    let mut b2 = sess2
        .batch("INSERT INTO slow_tbl (id)", BatchOptions::default())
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

#[tokio::test]
async fn ping_returns_result_with_trimmed_body_fallback_and_failover_endpoint() {
    let (addr, server) = spawn_raw_http_server(|req, mut sock| async move {
        let body = if req.starts_with("GET /empty/ping ") {
            ""
        } else {
            "Ok.\n"
        };
        let resp = format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        let _ = sock.write_all(resp.as_bytes()).await;
    })
    .await;

    let client = Client::from_options(Options::new(addr.clone())).unwrap();
    let res = client.ping().await.unwrap();
    assert!(res.ok);
    assert_eq!(res.message, "Ok.");
    assert_eq!(res.endpoint, format!("http://{addr}"));
    assert!(res.latency < Duration::from_secs(5));

    let empty_client = Client::from_options(Options::new(format!("http://{addr}/empty"))).unwrap();
    let empty_res = empty_client.ping().await.unwrap();
    assert!(empty_res.ok);
    assert_eq!(empty_res.message, "Ok.");
    assert_eq!(empty_res.endpoint, format!("http://{addr}/empty"));

    let dead_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead_addr = dead_listener.local_addr().unwrap().to_string();
    drop(dead_listener);

    let fo_client =
        Client::connect(&format!("coordinatordb://{dead_addr},{addr}/default")).unwrap();
    let fo_res = fo_client.ping().await.unwrap();
    assert!(fo_res.ok);
    assert_eq!(fo_res.message, "Ok.");
    assert_eq!(fo_res.endpoint, format!("http://{addr}"));

    server.abort();
}

#[test]
fn parse_dsn_handles_utf8_query_keys_trailing_slash_ipv6_and_headers() {
    use coordinatordb::parse_dsn;

    for dsn in [
        "coordinatordb://127.0.0.1:24702/default?привет=1",
        "coordinatordb://127.0.0.1:24702/default?日本語キー=1",
        "coordinatordb://127.0.0.1:24702/default?🚀🌟✨=1",
    ] {
        let err = parse_dsn(dsn).unwrap_err();
        assert!(matches!(err, Error::InvalidConfig(_)));
    }

    let opts =
        parse_dsn("coordinatordb://[::1]:24702/analytics/?header.X-Trace=t1&Header.X-Env=prod")
            .unwrap();
    assert_eq!(opts.database, "analytics");
    let eps = opts.resolve_endpoints().unwrap();
    assert_eq!(eps[0].host, "::1");
    assert_eq!(eps[0].port, 24702);
    assert_eq!(eps[0].authority(), "[::1]:24702");
    assert_eq!(opts.headers.get("X-Trace").map(String::as_str), Some("t1"));
    assert_eq!(opts.headers.get("X-Env").map(String::as_str), Some("prod"));

    assert!(parse_dsn("coordinatordb://127.0.0.1:24702/a/b/").is_err());
    assert!(parse_dsn("coordinatordb://127.0.0.1:24702//analytics").is_err());
}

#[tokio::test]
async fn tls_config_auto_enables_tls_when_ca_pem_set_without_enabled_flag() {
    use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, Issuer, KeyPair};
    use rustls::pki_types::{CertificateDer, PrivateKeyDer};
    use tokio_rustls::TlsAcceptor;

    let mut ca_params = CertificateParams::default();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca_params
        .distinguished_name
        .push(DnType::CommonName, "AutoTLS Test CA");
    let ca_key = KeyPair::generate().unwrap();
    let ca_cert = ca_params.self_signed(&ca_key).unwrap();
    let ca_issuer = Issuer::new(ca_params, &ca_key);

    let server_params = CertificateParams::new(vec!["127.0.0.1".to_string()]).unwrap();
    let server_key = KeyPair::generate().unwrap();
    let server_cert = server_params.signed_by(&server_key, &ca_issuer).unwrap();

    #[allow(deprecated)]
    let crypto_provider = Arc::new(rustls::crypto::ring::default_provider());
    let server_tls_cfg = rustls::ServerConfig::builder_with_provider(crypto_provider)
        .with_protocol_versions(&[&rustls::version::TLS13, &rustls::version::TLS12])
        .unwrap()
        .with_no_client_auth()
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
                let resp = "HTTP/1.1 200 OK\r\nContent-Length: 4\r\nConnection: close\r\n\r\nOk.\n";
                let _ = tls.write_all(resp.as_bytes()).await;
                let _ = tls.shutdown().await;
            }
        }
    });

    let mut opts = Options::new(addr.clone());
    opts.tls.ca_pem = Some(ca_cert.pem().into_bytes());
    assert!(!opts.tls.enabled);
    assert!(opts.tls.effective_enabled());

    let client = Client::from_options(opts).unwrap();
    let res = client.ping().await.unwrap();
    assert!(res.ok);
    assert_eq!(res.endpoint, format!("https://{addr}"));
    srv.abort();
}

#[tokio::test]
async fn connect_timeout_covers_stalled_tls_handshake() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let srv = tokio::spawn(async move {
        if let Ok((sock, _)) = listener.accept().await {
            tokio::time::sleep(Duration::from_secs(30)).await;
            drop(sock);
        }
    });

    let mut opts = Options::new(addr);
    opts.tls.enabled = true;
    opts.tls.verify = false;
    opts.connect_timeout = Duration::from_millis(120);
    opts.query_timeout = None;

    let client = Client::from_options(opts).unwrap();
    let start = std::time::Instant::now();
    let err = client.exec("SELECT 1").await.unwrap_err();
    let elapsed = start.elapsed();
    assert!(
        elapsed < Duration::from_secs(3),
        "TLS handshake should have timed out in ~120ms, took {elapsed:?}"
    );
    assert!(
        err.is_dial_failed() || err.is_timed_out(),
        "expected dial_failed/timed_out error on stalled TLS handshake, got {err:?}"
    );
    srv.abort();
}

#[tokio::test]
async fn session_exec_busy_guard_cancellation_safety_and_abort_wakeup() {
    let (addr, server) = spawn_raw_http_server(|req, mut sock| async move {
        if req.contains("session_close=1") {
            let _ = sock
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                .await;
            return;
        }
        if req.contains("SLOW_EXEC") {
            let _ = sock
                .write_all(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nX-CoordinatorDB-In-Transaction: 0\r\n\r\n")
                .await;
            tokio::time::sleep(Duration::from_secs(30)).await;
            return;
        }
        if req.contains("SLOW_QUERY") {
            let hdr = "HTTP/1.1 200 OK\r\nContent-Type: text/tab-separated-values; charset=UTF-8; header=present\r\nX-CoordinatorDB-In-Transaction: 0\r\nTransfer-Encoding: chunked\r\n\r\n9\r\nx\nUInt64\n\r\n";
            let _ = sock.write_all(hdr.as_bytes()).await;
            tokio::time::sleep(Duration::from_secs(30)).await;
            return;
        }
        if req.contains("HANG_HEADERS") {
            tokio::time::sleep(Duration::from_secs(30)).await;
            return;
        }
        let body = "x\nUInt64\n7\n";
        let resp = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/tab-separated-values; charset=UTF-8; header=present\r\nX-CoordinatorDB-In-Transaction: 0\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        let _ = sock.write_all(resp.as_bytes()).await;
    })
    .await;

    let client = Client::from_options(Options::new(addr)).unwrap();

    let sess1 = client.open_session(SessionOptions::default()).unwrap();
    let sess1_bg = sess1.clone();
    let bg = tokio::spawn(async move { sess1_bg.exec("SELECT 'SLOW_EXEC'").await });
    tokio::time::sleep(Duration::from_millis(50)).await;
    let busy = sess1.exec("SELECT 1").await.unwrap_err();
    assert!(matches!(busy, Error::SessionBusy));
    sess1.close().await.unwrap();
    let bg_res = tokio::time::timeout(Duration::from_secs(2), bg)
        .await
        .expect("in-flight exec must wake on session.close()")
        .unwrap();
    assert!(matches!(bg_res, Err(Error::SessionClosed)));

    let sess2 = client.open_session(SessionOptions::default()).unwrap();
    let mut rows = sess2.query("SELECT 'SLOW_QUERY'").await.unwrap();
    let reader_task = tokio::spawn(async move { rows.next_row().await });
    tokio::time::sleep(Duration::from_millis(50)).await;
    sess2.close().await.unwrap();
    let read_res = tokio::time::timeout(Duration::from_secs(2), reader_task)
        .await
        .expect("pending next_row() must wake immediately on session.close()")
        .unwrap();
    assert!(matches!(read_res, Err(Error::SessionClosed)));

    let sess3 = client.open_session(SessionOptions::default()).unwrap();
    let _ = tokio::time::timeout(
        Duration::from_millis(60),
        sess3.query("SELECT 'HANG_HEADERS'"),
    )
    .await;
    let _ = tokio::time::timeout(
        Duration::from_millis(60),
        sess3.exec("SELECT 'HANG_HEADERS'"),
    )
    .await;
    let v: u64 = sess3
        .query("SELECT 7")
        .await
        .unwrap()
        .scalar()
        .await
        .unwrap();
    assert_eq!(v, 7);
    sess3.close().await.unwrap();

    server.abort();
}

#[tokio::test]
async fn tx_options_headers_and_read_only_propagated_on_borrowed_session() {
    type RecordedRequests = Arc<Mutex<Vec<(String, bool, BTreeMap<String, String>)>>>;
    let seen: RecordedRequests = Arc::new(Mutex::new(Vec::new()));

    #[derive(Debug)]
    struct RecordingTransport {
        seen: RecordedRequests,
    }
    impl Transport for RecordingTransport {
        fn ping(&self, _t: Option<Duration>) -> BoxFuture<'_, coordinatordb::Result<PingResult>> {
            Box::pin(async {
                Ok(PingResult {
                    ok: true,
                    message: "Ok.".into(),
                    latency: Duration::ZERO,
                    endpoint: "http://mock".into(),
                })
            })
        }
        fn execute(
            &self,
            req: TransportRequest,
        ) -> BoxFuture<'_, coordinatordb::Result<TransportResponse>> {
            self.seen
                .lock()
                .unwrap()
                .push((req.sql.clone(), req.read_only, req.headers.clone()));
            Box::pin(async move {
                let body: ByteStream = if req.sql.starts_with("SELECT") {
                    Box::pin(OnceStream(Some(Bytes::from_static(b"x\nUInt64\n1\n"))))
                } else {
                    Box::pin(EmptyStream)
                };
                Ok(TransportResponse {
                    status: 200,
                    content_type: "text/tab-separated-values; charset=UTF-8; header=present"
                        .to_string(),
                    endpoint: "http://mock".to_string(),
                    in_transaction: Some(true),
                    query_id: req.query_id,
                    body,
                })
            })
        }
        fn insert(
            &self,
            req: InsertRequest,
        ) -> BoxFuture<'_, coordinatordb::Result<TransportInsertResponse>> {
            Box::pin(async move {
                Ok(TransportInsertResponse {
                    status: 200,
                    endpoint: "http://mock".to_string(),
                    in_transaction: Some(true),
                    query_id: req.query_id,
                })
            })
        }
        fn close_session(
            &self,
            _id: String,
            _h: BTreeMap<String, String>,
            _t: Option<Duration>,
        ) -> BoxFuture<'_, coordinatordb::Result<()>> {
            Box::pin(async { Ok(()) })
        }
    }

    let rec = Arc::new(RecordingTransport {
        seen: Arc::clone(&seen),
    });
    let client = Client::with_transport(Options::default(), rec).unwrap();
    let sess = client.open_session(SessionOptions::default()).unwrap();

    let tx = sess
        .begin_transaction(
            TxOptions::default()
                .read_only(true)
                .with_header("X-Tx-Tag", "ro-tx-1"),
        )
        .await
        .unwrap();

    let v: u64 = tx.query("SELECT 1").await.unwrap().scalar().await.unwrap();
    assert_eq!(v, 1);
    assert!(tx.batch("t", BatchOptions::default()).is_err());
    tx.commit().await.unwrap();

    let log = seen.lock().unwrap();
    assert_eq!(log.len(), 3);
    assert_eq!(log[0].0, "BEGIN READ ONLY");
    assert!(!log[0].1, "BEGIN READ ONLY must use POST");
    assert_eq!(
        log[0].2.get("X-Tx-Tag").map(String::as_str),
        Some("ro-tx-1")
    );
    assert!(log[1].0.starts_with("SELECT 1"));
    assert!(log[1].1, "SELECT inside read-only tx must use GET");
    assert_eq!(
        log[1].2.get("X-Tx-Tag").map(String::as_str),
        Some("ro-tx-1")
    );
    assert_eq!(log[2].0, "COMMIT");
    assert!(!log[2].1, "COMMIT must use POST");
    assert_eq!(
        log[2].2.get("X-Tx-Tag").map(String::as_str),
        Some("ro-tx-1")
    );
}

#[tokio::test]
async fn session_omits_database_param_on_session_check_1() {
    let seen_uris = Arc::new(Mutex::new(Vec::<String>::new()));
    let seen_srv = Arc::clone(&seen_uris);
    let (addr, server) = spawn_raw_http_server(move |req, mut sock| {
        let seen_srv = Arc::clone(&seen_srv);
        async move {
            let first_line = req.lines().next().unwrap_or("").to_string();
            seen_srv.lock().unwrap().push(first_line);
            let body = "x\nUInt64\n1\n";
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/tab-separated-values; charset=UTF-8; header=present\r\nX-CoordinatorDB-In-Transaction: 0\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = sock.write_all(resp.as_bytes()).await;
        }
    })
    .await;

    let client = Client::from_options(Options::new(addr)).unwrap();
    client
        .session(SessionOptions::default(), |sess| async move {
            let _: u64 = sess.query("SELECT 1").await?.scalar().await?;
            let _: u64 = sess.query("SELECT 1").await?.scalar().await?;
            Ok(())
        })
        .await
        .unwrap();

    let uris = seen_uris.lock().unwrap();
    assert!(uris[0].contains("database=default"));
    assert!(!uris[0].contains("session_check=1"));
    assert!(uris[1].contains("session_check=1"));
    assert!(!uris[1].contains("database="));
    assert!(uris[2].contains("session_close=1"));
    server.abort();
}

// =============================================================================
// Variant 3 v2 API Unit Tests
// =============================================================================

type RecordedInsert = (String, String, BTreeMap<String, String>);

#[derive(Debug, Default)]
struct CaptureTransport {
    requests: Mutex<Vec<TransportRequest>>,
    inserts: Mutex<Vec<RecordedInsert>>,
    close_count: AtomicUsize,
    next_body: Mutex<Option<Vec<u8>>>,
    next_error: Mutex<Option<(u16, String)>>,
}

impl CaptureTransport {
    fn set_tsv(&self, tsv: &str) {
        *self.next_body.lock().unwrap() = Some(tsv.as_bytes().to_vec());
    }
    fn set_tsv_bytes(&self, tsv: Vec<u8>) {
        *self.next_body.lock().unwrap() = Some(tsv);
    }
    fn set_server_error(&self, status: u16, body: &str) {
        *self.next_error.lock().unwrap() = Some((status, body.to_string()));
    }
}

impl Transport for CaptureTransport {
    fn ping(&self, _timeout: Option<Duration>) -> BoxFuture<'_, coordinatordb::Result<PingResult>> {
        Box::pin(async {
            Ok(PingResult {
                ok: true,
                message: "Ok.".to_string(),
                latency: Duration::from_millis(1),
                endpoint: "http://capture:24702".to_string(),
            })
        })
    }

    fn execute(
        &self,
        req: TransportRequest,
    ) -> BoxFuture<'_, coordinatordb::Result<TransportResponse>> {
        let qid = req.query_id.clone();
        self.requests.lock().unwrap().push(req);
        let err_opt = self.next_error.lock().unwrap().take();
        let body_opt = self.next_body.lock().unwrap().clone();
        Box::pin(async move {
            if let Some((status, body)) = err_opt {
                return Err(Error::Server(parse_server_error(status, &body, None)));
            }
            let payload =
                body_opt.unwrap_or_else(|| b"id\tname\nUInt64\tString\n1\talice\n".to_vec());
            Ok(TransportResponse {
                status: 200,
                content_type: "text/tab-separated-values; charset=UTF-8; header=present"
                    .to_string(),
                endpoint: "http://capture:24702".to_string(),
                in_transaction: None,
                query_id: qid,
                body: Box::pin(OnceStream(Some(Bytes::from(payload)))),
            })
        })
    }

    fn insert(
        &self,
        req: InsertRequest,
    ) -> BoxFuture<'_, coordinatordb::Result<TransportInsertResponse>> {
        let qid = req.query_id.clone();
        self.inserts.lock().unwrap().push((
            req.database.clone(),
            req.query.clone(),
            req.headers.clone(),
        ));
        let mut body = req.body;
        Box::pin(async move {
            use std::future::Future;
            struct Next<'a>(&'a mut ByteStream);
            impl Future for Next<'_> {
                type Output = Option<coordinatordb::Result<Bytes>>;
                fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
                    self.0.as_mut().poll_next(cx)
                }
            }
            while let Some(chunk) = Next(&mut body).await {
                let _ = chunk?;
            }
            Ok(TransportInsertResponse {
                status: 200,
                endpoint: "http://capture:24702".to_string(),
                in_transaction: None,
                query_id: qid,
            })
        })
    }

    fn close_session(
        &self,
        _session_id: String,
        _headers: BTreeMap<String, String>,
        _timeout: Option<Duration>,
    ) -> BoxFuture<'_, coordinatordb::Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn close(&self) -> BoxFuture<'_, coordinatordb::Result<()>> {
        self.close_count.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(()) })
    }
}

#[tokio::test]
async fn query_result_collectors_one_first_scalar_column_and_meta() {
    let mock = Arc::new(CaptureTransport::default());
    let client = Client::with_transport(Options::default(), mock.clone()).unwrap();

    // 1. Exactly 1 row -> one(), first(), scalar(), column(), columns(), column_types(), meta()
    mock.set_tsv("id\tname\nUInt64\tString\n42\talice\n");
    let qr = client.query("SELECT id, name FROM users").await.unwrap();
    assert_eq!(qr.columns(), vec!["id", "name"]);
    assert_eq!(qr.column_types().len(), 2);
    assert_eq!(qr.meta().endpoint, "http://capture:24702");
    assert_eq!(qr.meta().http_status, 200);
    let row = qr.one().await.unwrap();
    assert_eq!(row.get_by_name::<u64>("id").unwrap(), 42);
    assert_eq!(row.get_by_name::<String>("name").unwrap(), "alice");

    // 2. 0 rows -> one() returns NoRows, scalar() returns NoRows, first() returns None, column() returns empty Vec
    mock.set_tsv("id\tname\nUInt64\tString\n");
    assert!(client
        .query("SELECT id, name FROM empty")
        .await
        .unwrap()
        .one()
        .await
        .unwrap_err()
        .is_no_rows());
    assert!(client
        .query("SELECT id FROM empty")
        .await
        .unwrap()
        .scalar::<u64>()
        .await
        .unwrap_err()
        .is_no_rows());
    assert!(client
        .query("SELECT id FROM empty")
        .await
        .unwrap()
        .first()
        .await
        .unwrap()
        .is_none());
    let empty_col: Vec<u64> = client
        .query("SELECT id FROM empty")
        .await
        .unwrap()
        .column("id")
        .await
        .unwrap();
    assert!(empty_col.is_empty());

    // 3. >1 rows -> one() returns TooManyRows, first() returns row 0, column() collects by index and name
    mock.set_tsv("id\tname\nUInt64\tString\n1\talice\n2\tbob\n3\tcarol\n");
    assert!(client
        .query("SELECT id, name FROM users")
        .await
        .unwrap()
        .one()
        .await
        .unwrap_err()
        .is_too_many_rows());
    let first = client
        .query("SELECT id, name FROM users")
        .await
        .unwrap()
        .first()
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first.get::<u64>(0).unwrap(), 1);
    let ids: Vec<u64> = client
        .query("SELECT id, name FROM users")
        .await
        .unwrap()
        .column(0)
        .await
        .unwrap();
    assert_eq!(ids, vec![1, 2, 3]);
    let names: Vec<String> = client
        .query("SELECT id, name FROM users")
        .await
        .unwrap()
        .column("name")
        .await
        .unwrap();
    assert_eq!(names, vec!["alice", "bob", "carol"]);
}

#[tokio::test]
async fn immutable_scoped_clones_share_pool_raw_strings_and_non_owning_close() {
    let mock = Arc::new(CaptureTransport::default());
    let root = Client::with_transport(Options::default(), mock.clone()).unwrap();

    let scoped = root
        .with_database("tenant_a")
        .with_read_only(true)
        .with_timeout(Duration::from_secs(7))
        .with_raw_strings(true)
        .with_header("X-Tenant", "a")
        .with_headers([("x-tenant", "a-override"), ("X-Trace", "tr-1")]);

    // Parent remains completely unmodified!
    assert_eq!(root.config().database, "default");
    assert!(!root.config().read_only);
    assert!(!root.config().raw_strings);
    assert_eq!(root.config().query_timeout, None);
    assert!(root.config().headers.is_empty());
    assert!(!root.is_closed());
    assert!(!scoped.is_closed());
    assert!(root.transport().ping(None).await.unwrap().ok);

    // Scoped client with_raw_strings(true) decodes arbitrary non-UTF-8 bytes without RequestOptions!
    let mut raw_tsv = b"data\nString\n".to_vec();
    raw_tsv.extend_from_slice(&[0xff, 0xfe, 0x01]);
    raw_tsv.push(b'\n');
    mock.set_tsv_bytes(raw_tsv);

    let row = scoped
        .query("SELECT data FROM blobs")
        .await
        .unwrap()
        .one()
        .await
        .unwrap();
    assert_eq!(
        row.get_value(0).unwrap(),
        &Value::Bytes(vec![0xff, 0xfe, 0x01])
    );
    // And RequestOptions::raw_strings(false) overrides scoped with_raw_strings(true)
    mock.set_tsv("data\nString\nhello\n");
    let text_row = scoped
        .query_with(
            "SELECT 'hello'",
            RequestOptions::default().raw_strings(false),
        )
        .await
        .unwrap()
        .one()
        .await
        .unwrap();
    assert_eq!(
        text_row.get_value(0).unwrap(),
        &Value::String("hello".into())
    );

    let _ = root.exec("SELECT 1").await.unwrap();

    {
        let reqs = mock.requests.lock().unwrap();
        assert_eq!(reqs.len(), 3);
        assert_eq!(reqs[0].database, "tenant_a");
        assert!(reqs[0].read_only);
        assert_eq!(reqs[0].timeout, Some(Duration::from_secs(7)));
        assert_eq!(
            reqs[0].headers.get("x-tenant").map(String::as_str),
            Some("a-override")
        );
        assert_eq!(
            reqs[0].headers.get("X-Trace").map(String::as_str),
            Some("tr-1")
        );

        assert_eq!(reqs[2].database, "default");
        assert!(!reqs[2].read_only);
        assert_eq!(reqs[2].timeout, None);
        assert!(reqs[2].headers.is_empty());
    }

    // Closing a scoped clone marks only the clone closed and MUST NOT close the shared transport pool!
    scoped.close().await.unwrap();
    assert!(scoped.is_closed());
    assert!(!root.is_closed());
    assert_eq!(mock.close_count.load(Ordering::SeqCst), 0);
    assert!(matches!(
        scoped.exec("SELECT 1").await.unwrap_err(),
        Error::Closed
    ));

    // Root client still operates normally!
    assert!(root.ping().await.unwrap().ok);

    // Closing the root client DOES close the shared transport pool!
    root.close().await.unwrap();
    assert!(root.is_closed());
    assert_eq!(mock.close_count.load(Ordering::SeqCst), 1);
    assert!(matches!(root.ping().await.unwrap_err(), Error::Closed));
    // Idempotent second close
    root.close().await.unwrap();
    assert_eq!(mock.close_count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn insert_safely_quotes_identifiers_and_inherits_scope() {
    let mock = Arc::new(CaptureTransport::default());
    let root = Client::with_transport(Options::default(), mock.clone()).unwrap();
    let scoped = root.with_database("analytics").with_header("X-Svc", "1");

    // Malicious identifier attempting SQL injection via backslash-escaped double quote
    let evil = "a\\\"; DROP TABLE x; --";
    let expected_quoted = "\"a\\\\\"\"; DROP TABLE x; --\"";

    let ins_res = scoped
        .insert_with(
            evil,
            vec![vec![Value::Uint(1)]],
            InsertOptions::default().with_columns(["col\"1"]),
        )
        .await
        .unwrap();
    assert_eq!(ins_res.rows_sent, 1);
    assert_eq!(ins_res.batches, 1);
    assert_eq!(ins_res.endpoint, "http://capture:24702");

    let inserts = mock.inserts.lock().unwrap();
    assert_eq!(inserts[0].0, "analytics");
    assert_eq!(
        inserts[0].1,
        format!("INSERT INTO {expected_quoted} (\"col\"\"1\") FORMAT sql_values")
    );
    assert_eq!(inserts[0].2.get("X-Svc").map(String::as_str), Some("1"));
}

#[tokio::test]
async fn unified_executor_trait_works_polymorphically_across_client_session_and_tx() {
    async fn run_via_dyn_executor(exec: &dyn Executor) -> coordinatordb::Result<u64> {
        exec.exec("SELECT 1").await?;
        let ins = exec
            .insert("events", InsertData::from(vec![vec![Value::Uint(7)]]))
            .await?;
        assert_eq!(ins.rows_sent, 1);
        let mut b = exec.batch("events", BatchOptions::default())?;
        b.append(&[Value::Uint(8)]).await?;
        assert_eq!(b.send().await?.rows_sent, 1);
        let exp = exec.export("SELECT 1", Format::JsonLines).await?;
        let _ = exp.bytes().await?;
        exec.query("SELECT id FROM events").await?.scalar().await
    }

    async fn run_via_impl_executor(exec: &impl Executor) -> coordinatordb::Result<u64> {
        exec.query("SELECT id FROM events").await?.scalar().await
    }

    let mock = Arc::new(CaptureTransport::default());
    mock.set_tsv("id\nUInt64\n99\n");
    let client = Client::with_transport(Options::default(), mock.clone()).unwrap();

    assert_eq!(run_via_dyn_executor(&client).await.unwrap(), 99);
    assert_eq!(run_via_impl_executor(&client).await.unwrap(), 99);

    let sess = client.open_session(SessionOptions::default()).unwrap();
    assert_eq!(run_via_dyn_executor(&sess).await.unwrap(), 99);
    assert_eq!(run_via_impl_executor(&sess).await.unwrap(), 99);

    let tx = sess.begin_transaction(TxOptions::default()).await.unwrap();
    assert_eq!(run_via_dyn_executor(&tx).await.unwrap(), 99);
    assert_eq!(run_via_impl_executor(&tx).await.unwrap(), 99);
    tx.commit().await.unwrap();
    sess.close().await.unwrap();
}

#[tokio::test]
async fn lifecycle_hooks_run_in_order_redact_auth_and_isolate_panics() {
    let mock = Arc::new(CaptureTransport::default());
    let events = Arc::new(Mutex::new(Vec::<String>::new()));

    let ev1 = Arc::clone(&events);
    let ev1_after = Arc::clone(&events);
    let hook1 = Hooks::new()
        .on_before_request(move |e| {
            let auth = e
                .headers
                .get("Authorization")
                .cloned()
                .unwrap_or_else(|| "none".into());
            ev1.lock()
                .unwrap()
                .push(format!("h1:before:{}:{auth}", e.method));
        })
        .on_after_response(move |e| {
            ev1_after
                .lock()
                .unwrap()
                .push(format!("h1:after:{}:{}", e.http_status, e.endpoint));
        });

    let ev2 = Arc::clone(&events);
    let ev2_err = Arc::clone(&events);
    let hook2 = Hooks::new()
        .on_before_request(move |_| {
            ev2.lock().unwrap().push("h2:before:panic".into());
            panic!("user hook bug must not break client!");
        })
        .on_error(move |e| {
            ev2_err.lock().unwrap().push(format!(
                "h2:error:{:?}:{}",
                e.http_status,
                e.error.is_permission()
            ));
        });

    let mut opts = Options::default();
    opts.hooks.push(hook1);
    let root = Client::with_transport(opts, mock.clone()).unwrap();
    let hooked = root
        .with_header("Authorization", "Basic c2VjcmV0")
        .with_hook(hook2);

    // 1. Successful request -> hook1 before (redacted!), hook2 before (panics safely!), hook1 after
    let res = hooked.exec("SELECT 1").await.unwrap();
    assert_eq!(res.http_status, 200);
    assert_eq!(res.endpoint, "http://capture:24702");

    // 2. Server error -> on_error hook fires with typed error classification
    mock.set_server_error(
        403,
        "CoordinatorDB::Exception [code=1106 name=ACCESS_DENIED]: denied",
    );
    let err = hooked.exec("DROP TABLE x").await.unwrap_err();
    assert!(err.is_permission());
    assert_eq!(err.server_kind(), Some(ServerErrorKind::Permission));

    let log = events.lock().unwrap().clone();
    assert_eq!(
        log,
        vec![
            "h1:before:POST:[REDACTED]",
            "h2:before:panic",
            "h1:after:200:http://capture:24702",
            "h1:before:POST:[REDACTED]",
            "h2:before:panic",
            "h2:error:Some(403):true",
        ]
    );
}

#[tokio::test]
async fn export_save_to_write_to_and_into_stream_work() {
    let mock = Arc::new(CaptureTransport::default());
    mock.set_tsv("{\"id\":1}\n{\"id\":2}\n");
    let client = Client::with_transport(Options::default(), mock.clone()).unwrap();

    // save_to writes file in O(1) memory
    let tmp = std::env::temp_dir().join(format!(
        "coordinatordb-export-test-{}.ndjson",
        coordinatordb::Uuid::new_v4()
    ));
    let exp = client.export("SELECT 1", Format::JsonLines).await.unwrap();
    assert_eq!(exp.meta().http_status, 200);
    let written = exp.save_to(&tmp).await.unwrap();
    assert_eq!(written, 18);
    assert_eq!(
        std::fs::read_to_string(&tmp).unwrap(),
        "{\"id\":1}\n{\"id\":2}\n"
    );
    let _ = std::fs::remove_file(&tmp);

    // write_to streams directly into an async writer
    let mut sink = Vec::new();
    let exp_w = client.export("SELECT 1", Format::JsonLines).await.unwrap();
    let written_w = exp_w.write_to(&mut sink).await.unwrap();
    assert_eq!(written_w, 18);
    assert_eq!(sink, b"{\"id\":1}\n{\"id\":2}\n");

    // into_stream releases session active-stream guard when finished/dropped
    let sess = client.open_session(SessionOptions::default()).unwrap();
    let exp2 = sess.export("SELECT 1", Format::JsonLines).await.unwrap();
    let stream = exp2.into_stream();
    // Session is busy while stream is alive
    assert!(matches!(
        sess.exec("SELECT 1").await.unwrap_err(),
        Error::SessionBusy
    ));
    drop(stream);
    // Dropping stream immediately releases session!
    sess.exec("SELECT 1").await.unwrap();
    sess.close().await.unwrap();
}

#[tokio::test]
async fn session_typed_state_helpers_quote_identifiers_and_encode_literals() {
    let mock = Arc::new(CaptureTransport::default());
    mock.set_tsv("x\nUInt64\n7\n");
    let client = Client::with_transport(Options::default(), mock.clone()).unwrap();

    let val: u64 = client
        .session(SessionOptions::default(), |sess| async move {
            sess.use_database("my\"db").await?;
            sess.set("max_threads", 4u64).await?;
            sess.prepare("get\"item", "SELECT $1").await?;
            let v: u64 = sess
                .execute_prepared("get\"item", &[Value::Uint(7), Value::from("a'b")])
                .await?
                .scalar()
                .await?;
            sess.deallocate("get\"item").await?;
            Ok(v)
        })
        .await
        .unwrap();
    assert_eq!(val, 7);

    let reqs = mock.requests.lock().unwrap();
    assert_eq!(reqs[0].sql, "USE \"my\"\"db\"");
    assert_eq!(reqs[1].sql, "SET \"max_threads\" = 4");
    assert_eq!(reqs[2].sql, "PREPARE \"get\"\"item\" AS SELECT $1");
    assert_eq!(
        reqs[3].sql,
        "EXECUTE \"get\"\"item\"(7, 'a\\'b')\nFORMAT tsv_with_column_names_and_types"
    );
    assert_eq!(reqs[4].sql, "DEALLOCATE PREPARE \"get\"\"item\"");
}

// =============================================================================
// Feature Block 1: Per-Query SETTINGS, Gzip Compression & Query Correlation ID
// =============================================================================

#[tokio::test]
async fn per_query_settings_wire_encoding_precedence_session_close_and_validation() {
    let seen_lines = Arc::new(Mutex::new(Vec::<String>::new()));
    let seen_srv = Arc::clone(&seen_lines);
    let (addr, server) = spawn_raw_http_server(move |req, mut sock| {
        let seen_srv = Arc::clone(&seen_srv);
        async move {
            let first_line = req.lines().next().unwrap_or("").to_string();
            seen_srv.lock().unwrap().push(first_line.clone());
            let resp = if first_line.contains("session_close=1") || first_line.contains("INSERT") {
                "HTTP/1.1 200 OK\r\nX-CoordinatorDB-In-Transaction: 0\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    .to_string()
            } else {
                let body = "x\nUInt64\n1\n";
                format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/tab-separated-values; charset=UTF-8; header=present\r\nX-CoordinatorDB-In-Transaction: 0\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                )
            };
            let _ = sock.write_all(resp.as_bytes()).await;
        }
    })
    .await;

    // Formatting check for SettingValue
    assert_eq!(SettingValue::from(true).as_str(), "1");
    assert_eq!(SettingValue::from(false).as_str(), "0");
    assert_eq!(SettingValue::from(42i64).as_str(), "42");
    assert_eq!(SettingValue::from(1.5f64).as_str(), "1.5");
    assert_eq!(SettingValue::from("raw_val").as_str(), "raw_val");

    let root = Client::from_options(Options::new(addr)).unwrap();
    let scoped = root
        .with_setting("max_threads", 4)
        .with_settings([("async_insert", true), ("wait_for_async_insert", false)]);

    // Parent stays immutable
    assert!(root.config().settings.is_empty());

    // 1. GET / with client-scoped settings overridden by per-request settings
    let _: u64 = scoped
        .with_read_only(true)
        .query_with(
            "SELECT 1",
            RequestOptions::default()
                .with_setting("max_threads", 8)
                .with_setting("max_execution_time", 12.5f64),
        )
        .await
        .unwrap()
        .scalar()
        .await
        .unwrap();

    // 2. POST / exec
    scoped.exec("SELECT 1").await.unwrap();

    // 3. Streaming INSERT with InsertOptions::with_setting overriding client setting
    scoped
        .insert_with(
            "events",
            vec![vec![Value::Uint(1)]],
            InsertOptions::default()
                .with_columns(["id"])
                .with_setting("wait_for_async_insert", true),
        )
        .await
        .unwrap();

    // 4. Streaming Batch with BatchOptions::with_setting
    let mut batch = scoped
        .batch(
            "events",
            BatchOptions::default()
                .with_columns(["id"])
                .with_setting("async_insert", true)
                .with_setting("wait_for_async_insert", true),
        )
        .unwrap();
    batch.append(&[Value::Uint(2)]).await.unwrap();
    batch.send().await.unwrap();

    // 5. Session inherits client settings on query/exec, NEVER emits settings on session_close=1!
    scoped
        .session(SessionOptions::default(), |sess| async move {
            let _: u64 = sess.query("SELECT 1").await?.scalar().await?;
            Ok(())
        })
        .await
        .unwrap();

    {
        let lines = seen_lines.lock().unwrap();
        // GET query: max_threads=8 (override!), async_insert=1, wait_for_async_insert=0, max_execution_time=12.5
        assert!(lines[0].starts_with("GET /?"));
        assert!(lines[0].contains("max_threads=8"), "got {}", lines[0]);
        assert!(!lines[0].contains("max_threads=4"), "got {}", lines[0]);
        assert!(lines[0].contains("async_insert=1"), "got {}", lines[0]);
        assert!(
            lines[0].contains("wait_for_async_insert=0"),
            "got {}",
            lines[0]
        );
        assert!(
            lines[0].contains("max_execution_time=12.5"),
            "got {}",
            lines[0]
        );

        // POST exec: inherits max_threads=4
        assert!(lines[1].starts_with("POST /?"));
        assert!(lines[1].contains("max_threads=4"), "got {}", lines[1]);

        // INSERT: wait_for_async_insert=1 override + async_insert=1
        assert!(lines[2].contains("async_insert=1"), "got {}", lines[2]);
        assert!(
            lines[2].contains("wait_for_async_insert=1"),
            "got {}",
            lines[2]
        );

        // Batch: async_insert=1 + wait_for_async_insert=1
        assert!(lines[3].contains("async_insert=1"), "got {}", lines[3]);
        assert!(
            lines[3].contains("wait_for_async_insert=1"),
            "got {}",
            lines[3]
        );

        // Session query inherits max_threads=4
        assert!(lines[4].contains("max_threads=4"), "got {}", lines[4]);

        // session_close=1 MUST NEVER contain settings!
        assert!(lines[5].contains("session_close=1"), "got {}", lines[5]);
        assert!(!lines[5].contains("max_threads"), "got {}", lines[5]);
        assert!(!lines[5].contains("async_insert"), "got {}", lines[5]);
    }

    // 6. Validation: empty and reserved setting keys MUST fail with Error::InvalidConfig
    for bad_key in [
        "",
        "   ",
        "query",
        "QUERY",
        "database",
        "session_id",
        "session_timeout",
        "session_check",
        "session_close",
        "param_x",
        "PARAM_Y",
    ] {
        let err = root
            .with_setting(bad_key, "1")
            .exec("SELECT 1")
            .await
            .unwrap_err();
        assert!(
            matches!(err, Error::InvalidConfig(_)),
            "expected InvalidConfig for setting {bad_key:?}, got {err:?}"
        );
    }

    server.abort();
}

#[cfg(feature = "gzip")]
#[tokio::test]
async fn gzip_compression_sends_accept_encoding_and_streams_decompressed_response() {
    use flate2::write::GzEncoder;
    use flate2::Compression;
    use std::io::Write as _;

    let seen_accept = Arc::new(Mutex::new(Vec::<bool>::new()));
    let seen_srv = Arc::clone(&seen_accept);
    let mode = Arc::new(AtomicUsize::new(0));
    let mode_srv = Arc::clone(&mode);

    let (addr, server) = spawn_raw_http_server(move |req, mut sock| {
        let seen_srv = Arc::clone(&seen_srv);
        let mode_srv = Arc::clone(&mode_srv);
        async move {
            let has_gzip = req.to_ascii_lowercase().contains("accept-encoding: gzip");
            seen_srv.lock().unwrap().push(has_gzip);
            let cur = mode_srv.load(Ordering::SeqCst);

            if cur == 0 {
                // Gzip-compressed multi-row TSV response
                let mut tsv = String::from("id\tname\nUInt64\tString\n");
                for i in 1u64..=500 {
                    tsv.push_str(&format!("{i}\trow_{i}\n"));
                }
                let mut enc = GzEncoder::new(Vec::new(), Compression::default());
                enc.write_all(tsv.as_bytes()).unwrap();
                let compressed = enc.finish().unwrap();

                let header = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/tab-separated-values; charset=UTF-8; header=present\r\nContent-Encoding: gzip\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    compressed.len()
                );
                let _ = sock.write_all(header.as_bytes()).await;
                let _ = sock.write_all(&compressed).await;
            } else if cur == 1 {
                // Uncompressed response even though client sent Accept-Encoding: gzip
                let body = "x\nUInt64\n77\n";
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/tab-separated-values; charset=UTF-8; header=present\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            } else {
                // Gzip-compressed server error response
                let err_body = "CoordinatorDB::Exception [code=1002 name=UNKNOWN_TABLE]: missing";
                let mut enc = GzEncoder::new(Vec::new(), Compression::default());
                enc.write_all(err_body.as_bytes()).unwrap();
                let compressed = enc.finish().unwrap();
                let header = format!(
                    "HTTP/1.1 400 Bad Request\r\nContent-Encoding: gzip\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    compressed.len()
                );
                let _ = sock.write_all(header.as_bytes()).await;
                let _ = sock.write_all(&compressed).await;
            }
        }
    })
    .await;

    let client = Client::from_options(Options::new(addr))
        .unwrap()
        .with_compression(true);

    // 1. Gzip streaming TSV query
    let rows = client
        .query("SELECT id, name FROM t")
        .await
        .unwrap()
        .all()
        .await
        .unwrap();
    assert_eq!(rows.len(), 500);
    assert_eq!(rows[0].get_by_name::<u64>("id").unwrap(), 1);
    assert_eq!(rows[499].get_by_name::<String>("name").unwrap(), "row_500");

    // 2. Plain uncompressed response succeeds seamlessly
    mode.store(1, Ordering::SeqCst);
    let val: u64 = client
        .query("SELECT 77")
        .await
        .unwrap()
        .scalar()
        .await
        .unwrap();
    assert_eq!(val, 77);

    // 3. Gzipped error response decodes into structured ServerError
    mode.store(2, Ordering::SeqCst);
    let err = client.exec("SELECT * FROM missing").await.unwrap_err();
    assert!(err.is_code(ErrorCode::UNKNOWN_TABLE));
    assert_eq!(err.as_server().unwrap().message, "missing");

    assert_eq!(*seen_accept.lock().unwrap(), vec![true, true, true]);
    server.abort();
}

#[cfg(not(feature = "gzip"))]
#[tokio::test]
async fn gzip_response_without_gzip_feature_returns_clear_error() {
    // Valid minimal gzip payload for "x\nUInt64\n1\n"
    const GZIP_PAYLOAD: &[u8] = &[
        0x1f, 0x8b, 0x08, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x03, 0xab, 0xe0, 0x0a, 0xf5, 0xcc,
        0x2b, 0x31, 0x33, 0xe1, 0x32, 0xe4, 0x02, 0x00, 0x5c, 0x1e, 0x2c, 0x26, 0x0b, 0x00, 0x00,
        0x00,
    ];
    let (addr, server) = spawn_raw_http_server(|_req, mut sock| async move {
        let header = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/tab-separated-values; charset=UTF-8; header=present\r\nContent-Encoding: gzip\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            GZIP_PAYLOAD.len()
        );
        let _ = sock.write_all(header.as_bytes()).await;
        let _ = sock.write_all(GZIP_PAYLOAD).await;
    })
    .await;

    let client = Client::from_options(Options::new(addr)).unwrap();
    let err = client.query("SELECT 1").await.unwrap_err();
    assert!(
        matches!(err, Error::InvalidConfig(ref m) if m.contains("gzip")),
        "expected clear InvalidConfig error mentioning gzip, got {err:?}"
    );
    server.abort();
}

#[tokio::test]
async fn query_correlation_id_header_meta_hooks_and_validation() {
    let seen_headers = Arc::new(Mutex::new(Vec::<String>::new()));
    let seen_srv = Arc::clone(&seen_headers);
    let echo_override = Arc::new(AtomicUsize::new(0));
    let echo_srv = Arc::clone(&echo_override);

    let (addr, server) = spawn_raw_http_server(move |req, mut sock| {
        let seen_srv = Arc::clone(&seen_srv);
        let echo_srv = Arc::clone(&echo_srv);
        async move {
            seen_srv.lock().unwrap().push(req);
            let mode = echo_srv.load(Ordering::SeqCst);
            if mode == 2 {
                let body = "CoordinatorDB::Exception [code=1001 name=SYNTAX_ERROR]: bad";
                let resp = format!(
                    "HTTP/1.1 400 Bad Request\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = sock.write_all(resp.as_bytes()).await;
                return;
            }
            let extra = if mode == 1 {
                "X-CoordinatorDB-Query-Id: srv-echoed-99\r\n"
            } else {
                ""
            };
            let body = "x\nUInt64\n1\n";
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/tab-separated-values; charset=UTF-8; header=present\r\n{extra}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = sock.write_all(resp.as_bytes()).await;
        }
    })
    .await;

    let hook_log = Arc::new(Mutex::new(Vec::<String>::new()));
    let h_before = Arc::clone(&hook_log);
    let h_after = Arc::clone(&hook_log);
    let h_err = Arc::clone(&hook_log);

    let client = Client::from_options(Options::new(addr))
        .unwrap()
        .with_query_id("client-qid-1")
        .with_hook(
            Hooks::new()
                .on_before_request(move |e| {
                    h_before
                        .lock()
                        .unwrap()
                        .push(format!("before:{:?}", e.query_id));
                })
                .on_after_response(move |e| {
                    h_after
                        .lock()
                        .unwrap()
                        .push(format!("after:{:?}", e.query_id));
                })
                .on_error(move |e| {
                    h_err
                        .lock()
                        .unwrap()
                        .push(format!("error:{:?}", e.query_id));
                }),
        );

    // 1. No server echo -> meta.query_id falls back to sent query_id
    let qr1 = client.query("SELECT 1").await.unwrap();
    assert_eq!(qr1.meta().query_id.as_deref(), Some("client-qid-1"));
    let _ = qr1.scalar::<u64>().await.unwrap();

    // 2. Per-request override + server echo -> meta.query_id prefers server-echoed value
    echo_override.store(1, Ordering::SeqCst);
    let qr2 = client
        .query_with(
            "SELECT 1",
            RequestOptions::default().with_query_id("req-qid-2"),
        )
        .await
        .unwrap();
    assert_eq!(qr2.meta().query_id.as_deref(), Some("srv-echoed-99"));
    let _ = qr2.scalar::<u64>().await.unwrap();

    // 3. Error event carries query_id
    echo_override.store(2, Ordering::SeqCst);
    let _ = client.exec("BAD SQL").await.unwrap_err();

    {
        let raw_reqs = seen_headers.lock().unwrap();
        assert!(raw_reqs[0]
            .to_ascii_lowercase()
            .contains("x-coordinatordb-query-id: client-qid-1"));
        assert!(raw_reqs[1]
            .to_ascii_lowercase()
            .contains("x-coordinatordb-query-id: req-qid-2"));
    }

    let log = hook_log.lock().unwrap().clone();
    assert_eq!(
        log,
        vec![
            "before:Some(\"client-qid-1\")",
            "after:Some(\"client-qid-1\")",
            "before:Some(\"req-qid-2\")",
            "after:Some(\"srv-echoed-99\")",
            "before:Some(\"client-qid-1\")",
            "error:Some(\"client-qid-1\")",
        ]
    );

    // 4. Invalid query_id (empty, CR, LF, NUL) rejected with Error::InvalidConfig
    for bad in ["", "   ", "a\rb", "a\nb", "a\0b"] {
        let err = client
            .with_query_id(bad)
            .exec("SELECT 1")
            .await
            .unwrap_err();
        assert!(
            matches!(err, Error::InvalidConfig(_)),
            "expected InvalidConfig for query_id {bad:?}, got {err:?}"
        );
    }

    server.abort();
}

// =============================================================================
// Feature Block 2: Retry-After Parsing & Endpoint Cooldown Circuit Breaker
// =============================================================================

#[test]
fn parse_retry_after_supports_delta_seconds_and_imf_fixdate() {
    // Delta seconds
    assert_eq!(
        parse_retry_after("0", UNIX_EPOCH),
        Some(Duration::from_secs(0))
    );
    assert_eq!(
        parse_retry_after("5", UNIX_EPOCH),
        Some(Duration::from_secs(5))
    );
    assert_eq!(
        parse_retry_after(" 120 ", UNIX_EPOCH),
        Some(Duration::from_secs(120))
    );
    assert_eq!(parse_retry_after("-1", UNIX_EPOCH), None);
    assert_eq!(parse_retry_after("abc", UNIX_EPOCH), None);
    assert_eq!(parse_retry_after("", UNIX_EPOCH), None);

    // IMF-fixdate HTTP-date: Wed, 21 Oct 2026 07:28:00 GMT
    // 2026-10-21T07:28:00Z -> Unix timestamp = 1792567680
    let target_secs = 1_792_567_680u64;
    let now_before = UNIX_EPOCH + Duration::from_secs(target_secs - 15);
    assert_eq!(
        parse_retry_after("Wed, 21 Oct 2026 07:28:00 GMT", now_before),
        Some(Duration::from_secs(15))
    );

    // Past HTTP-date clamps to 0s
    let now_after = UNIX_EPOCH + Duration::from_secs(target_secs + 60);
    assert_eq!(
        parse_retry_after("Wed, 21 Oct 2026 07:28:00 GMT", now_after),
        Some(Duration::ZERO)
    );

    // Invalid dates rejected
    assert_eq!(
        parse_retry_after("Wed, 31 Feb 2026 07:28:00 GMT", UNIX_EPOCH),
        None
    );
    assert_eq!(
        parse_retry_after("Wed, 21 Oct 2026 25:00:00 GMT", UNIX_EPOCH),
        None
    );
    assert_eq!(
        parse_retry_after("Wed, 21 Oct 2026 07:28:00 PST", UNIX_EPOCH),
        None
    );
}

#[tokio::test]
async fn retry_transport_honors_retry_after_capped_by_max_delay_and_timeout() {
    let attempts = Arc::new(AtomicUsize::new(0));
    let attempts_srv = Arc::clone(&attempts);
    let retry_after_val = Arc::new(Mutex::new("1".to_string()));
    let ra_srv = Arc::clone(&retry_after_val);

    let (addr, server) = spawn_raw_http_server(move |_req, mut sock| {
        let attempts_srv = Arc::clone(&attempts_srv);
        let ra_srv = Arc::clone(&ra_srv);
        async move {
            let n = attempts_srv.fetch_add(1, Ordering::SeqCst);
            if n == 0 {
                let ra = ra_srv.lock().unwrap().clone();
                let body = "CoordinatorDB::Exception [code=6003 name=TOO_MANY_QUERIES]: busy";
                let resp = format!(
                    "HTTP/1.1 503 Service Unavailable\r\nRetry-After: {ra}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = sock.write_all(resp.as_bytes()).await;
                return;
            }
            let body = "x\nUInt64\n9\n";
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/tab-separated-values; charset=UTF-8; header=present\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = sock.write_all(resp.as_bytes()).await;
        }
    })
    .await;

    // 1. Without retries, ServerError exposes parsed retry_after = Some(1s)
    let no_retry = Client::from_options(Options::new(&addr)).unwrap();
    let err = no_retry
        .with_read_only(true)
        .query("SELECT 9")
        .await
        .unwrap_err();
    assert_eq!(
        err.as_server().unwrap().retry_after,
        Some(Duration::from_secs(1))
    );

    // 2. With RetryTransport and max_delay = 80ms, Retry-After: 1 is capped at 80ms!
    attempts.store(0, Ordering::SeqCst);
    let mut opts = Options::new(&addr);
    opts.retry = RetryPolicy {
        max_retries: 2,
        base_delay: Duration::from_millis(5),
        max_delay: Duration::from_millis(80),
    };
    let client = Client::from_options(opts).unwrap();
    let start = Instant::now();
    let val: u64 = client
        .with_read_only(true)
        .query("SELECT 9")
        .await
        .unwrap()
        .scalar()
        .await
        .unwrap();
    let elapsed = start.elapsed();
    assert_eq!(val, 9);
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    assert!(
        elapsed >= Duration::from_millis(70) && elapsed < Duration::from_millis(500),
        "expected capped Retry-After sleep (~80ms), got {elapsed:?}"
    );

    // 3. Caller timeout shorter than Retry-After -> MUST NOT sleep past caller timeout!
    attempts.store(0, Ordering::SeqCst);
    *retry_after_val.lock().unwrap() = "10".to_string();
    let mut opts2 = Options::new(&addr);
    opts2.retry = RetryPolicy {
        max_retries: 3,
        base_delay: Duration::from_millis(5),
        max_delay: Duration::from_secs(10),
    };
    let client2 = Client::from_options(opts2).unwrap();
    let start2 = Instant::now();
    let err2 = client2
        .with_read_only(true)
        .with_timeout(Duration::from_millis(60))
        .query("SELECT 9")
        .await
        .unwrap_err();
    let elapsed2 = start2.elapsed();
    assert!(err2.is_rate_limit());
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
    assert!(
        elapsed2 < Duration::from_millis(250),
        "RetryTransport slept past caller timeout: {elapsed2:?}"
    );

    server.abort();
}

#[tokio::test]
async fn endpoint_health_cooldown_skips_dead_node_and_supports_half_open_recovery() {
    assert_eq!(
        Options::default().failover_cooldown,
        DEFAULT_FAILOVER_COOLDOWN
    );

    // Part A: node1 returns 503 (cooled down), node2 returns 200 -> subsequent requests skip node1!
    let hits1 = Arc::new(AtomicUsize::new(0));
    let hits1_srv = Arc::clone(&hits1);
    let (addr1, srv1) = spawn_raw_http_server(move |_req, mut sock| {
        let hits1_srv = Arc::clone(&hits1_srv);
        async move {
            hits1_srv.fetch_add(1, Ordering::SeqCst);
            let body = "CoordinatorDB::Exception [code=5010 name=NOT_METASTORE_LEADER]: follower";
            let resp = format!(
                "HTTP/1.1 400 Bad Request\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = sock.write_all(resp.as_bytes()).await;
        }
    })
    .await;

    let hits2 = Arc::new(AtomicUsize::new(0));
    let hits2_srv = Arc::clone(&hits2);
    let (addr2, srv2) = spawn_raw_http_server(move |_req, mut sock| {
        let hits2_srv = Arc::clone(&hits2_srv);
        async move {
            hits2_srv.fetch_add(1, Ordering::SeqCst);
            let resp = "HTTP/1.1 200 OK\r\nContent-Length: 4\r\nConnection: close\r\n\r\nOk.\n";
            let _ = sock.write_all(resp.as_bytes()).await;
        }
    })
    .await;

    let opts = Options {
        addrs: vec![addr1.clone(), addr2.clone()],
        failover_cooldown: Duration::from_secs(5),
        ..Options::default()
    };
    let client = Client::from_options(opts).unwrap();

    for _ in 0..4 {
        let p = client.ping().await.unwrap();
        assert_eq!(p.endpoint, format!("http://{addr2}"));
    }
    assert_eq!(
        hits1.load(Ordering::SeqCst),
        1,
        "cooled-down node1 must only be dialed once"
    );
    assert_eq!(hits2.load(Ordering::SeqCst), 4);
    srv1.abort();
    srv2.abort();

    // Part B: Half-open probe fallback when ALL endpoints are in cooldown -> probes soonest-expiring first!
    let probe_order = Arc::new(Mutex::new(Vec::<&'static str>::new()));
    let n1_healthy = Arc::new(AtomicUsize::new(0));
    let n2_healthy = Arc::new(AtomicUsize::new(0));

    let po1 = Arc::clone(&probe_order);
    let h1_flag = Arc::clone(&n1_healthy);
    let (haddr1, hsrv1) = spawn_raw_http_server(move |_req, mut sock| {
        let po1 = Arc::clone(&po1);
        let h1_flag = Arc::clone(&h1_flag);
        async move {
            po1.lock().unwrap().push("n1");
            if h1_flag.load(Ordering::SeqCst) == 0 {
                // Long Retry-After (30s) so n1 expires MUCH later than n2!
                let body = "CoordinatorDB::Exception [code=6003 name=TOO_MANY_QUERIES]: busy";
                let resp = format!(
                    "HTTP/1.1 503 Service Unavailable\r\nRetry-After: 30\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            } else {
                let resp =
                    "HTTP/1.1 200 OK\r\nContent-Length: 4\r\nConnection: close\r\n\r\nOk.\n";
                let _ = sock.write_all(resp.as_bytes()).await;
            }
        }
    })
    .await;

    let po2 = Arc::clone(&probe_order);
    let h2_flag = Arc::clone(&n2_healthy);
    let (haddr2, hsrv2) = spawn_raw_http_server(move |_req, mut sock| {
        let po2 = Arc::clone(&po2);
        let h2_flag = Arc::clone(&h2_flag);
        async move {
            po2.lock().unwrap().push("n2");
            if h2_flag.load(Ordering::SeqCst) == 0 {
                // Short Retry-After (1s) -> n2 cooldown expires sooner than n1!
                let body = "CoordinatorDB::Exception [code=6003 name=TOO_MANY_QUERIES]: busy";
                let resp = format!(
                    "HTTP/1.1 503 Service Unavailable\r\nRetry-After: 1\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            } else {
                let resp =
                    "HTTP/1.1 200 OK\r\nContent-Length: 4\r\nConnection: close\r\n\r\nOk.\n";
                let _ = sock.write_all(resp.as_bytes()).await;
            }
        }
    })
    .await;

    let hopts = Options {
        addrs: vec![haddr1, haddr2.clone()],
        failover_cooldown: Duration::from_secs(2),
        ..Options::default()
    };
    let hclient = Client::from_options(hopts).unwrap();

    // First ping fails on BOTH n1 (cooldown 30s) and n2 (cooldown 2s).
    assert!(hclient.ping().await.is_err());
    assert_eq!(*probe_order.lock().unwrap(), vec!["n1", "n2"]);
    probe_order.lock().unwrap().clear();

    // Bring n2 back up while BOTH endpoints are still in cooldown!
    n2_healthy.store(1, Ordering::SeqCst);

    // Half-open probe MUST try n2 FIRST (its 2s cooldown expires before n1's 30s cooldown)!
    let recovered = hclient.ping().await.unwrap();
    assert_eq!(recovered.endpoint, format!("http://{haddr2}"));
    assert_eq!(*probe_order.lock().unwrap(), vec!["n2"]);

    // Subsequent ping stays on recovered n2 (its cooldown was cleared on success!)
    probe_order.lock().unwrap().clear();
    let again = hclient.ping().await.unwrap();
    assert_eq!(again.endpoint, format!("http://{haddr2}"));
    assert_eq!(*probe_order.lock().unwrap(), vec!["n2"]);

    hsrv1.abort();
    hsrv2.abort();
}

// =============================================================================
// Feature Block 3: Direct Auto-Mapping (FromRow + optional serde query_as)
// =============================================================================

#[derive(Debug, PartialEq, Eq)]
struct ManualUser {
    id: u64,
    name: String,
    note: Option<String>,
}

impl FromRow for ManualUser {
    fn from_row(row: &Row) -> coordinatordb::Result<Self> {
        Ok(Self {
            id: row.get_by_name("id")?,
            name: row.get_by_name("name")?,
            note: row.get_by_name("note")?,
        })
    }
}

#[tokio::test]
async fn zero_dep_from_row_collectors_work_without_serde() {
    let mock = Arc::new(CaptureTransport::default());
    let client = Client::with_transport(Options::default(), mock.clone()).unwrap();

    mock.set_tsv("id\tname\tnote\nUInt64\tString\tNullable(String)\n1\talice\thi\n2\tbob\t\\N\n");
    let users: Vec<ManualUser> = client
        .query("SELECT id, name, note FROM users")
        .await
        .unwrap()
        .all_from_row()
        .await
        .unwrap();
    assert_eq!(
        users,
        vec![
            ManualUser {
                id: 1,
                name: "alice".into(),
                note: Some("hi".into()),
            },
            ManualUser {
                id: 2,
                name: "bob".into(),
                note: None,
            },
        ]
    );

    let first: Option<ManualUser> = client
        .query("SELECT id, name, note FROM users")
        .await
        .unwrap()
        .first_from_row()
        .await
        .unwrap();
    assert_eq!(first.unwrap().id, 1);

    mock.set_tsv("id\tname\tnote\nUInt64\tString\tNullable(String)\n42\tcarol\t\\N\n");
    let one: ManualUser = client
        .query("SELECT id, name, note FROM users WHERE id = 42")
        .await
        .unwrap()
        .one_from_row()
        .await
        .unwrap();
    assert_eq!(one.id, 42);
    assert_eq!(one.name, "carol");
    assert_eq!(one.note, None);

    // Empty result -> one_from_row returns NoRows, first_from_row returns None
    mock.set_tsv("id\tname\tnote\nUInt64\tString\tNullable(String)\n");
    assert!(client
        .query("SELECT id, name, note FROM empty")
        .await
        .unwrap()
        .one_from_row::<ManualUser>()
        .await
        .unwrap_err()
        .is_no_rows());
    assert!(client
        .query("SELECT id, name, note FROM empty")
        .await
        .unwrap()
        .first_from_row::<ManualUser>()
        .await
        .unwrap()
        .is_none());
}

#[cfg(feature = "serde")]
#[tokio::test]
async fn serde_row_deserialize_and_query_as_across_client_session_and_tx() {
    #[derive(Debug, PartialEq, serde::Deserialize)]
    struct RichRecord {
        id: u64,
        signed_n: i64,
        big_u64: u64,
        score: f64,
        active: bool,
        name: String,
        opt: Option<String>,
        dec: Decimal,
        dec_str: String,
        dt: CoordinatorDate,
        tm: CoordinatorTime,
        ts: CoordinatorDateTime,
        u: Uuid,
        tags: Vec<String>,
        kv: BTreeMap<String, i64>,
    }

    let mock = Arc::new(CaptureTransport::default());
    let sample_uuid = "550e8400-e29b-41d4-a716-446655440000";
    let header =
        "id\tsigned_n\tbig_u64\tscore\tactive\tname\topt\tdec\tdec_str\tdt\ttm\tts\tu\ttags\tkv\n";
    let types = "UInt64\tInt64\tUInt64\tFloat64\tBool\tString\tNullable(String)\tDecimal(12, 2)\tDecimal(12, 2)\tDate\tTime\tDateTime('UTC')\tUUID\tArray(String)\tMap(String, Int64)\n";
    let row1 = format!(
        "1\t-42\t{}\t3.5\ttrue\talice\t\\N\t19.99\t19.99\t2026-12-20\t12:34:56\t2026-12-20 12:34:56\t{sample_uuid}\t['a','b']\t{{'k1':10,'k2':20}}\n",
        u64::MAX
    );
    mock.set_tsv(&format!("{header}{types}{row1}"));

    let client = Client::with_transport(Options::default(), mock.clone()).unwrap();

    // 1. Direct Client::query_as & Client::query_as_with
    let list: Vec<RichRecord> = client.query_as("SELECT * FROM rich").await.unwrap();
    assert_eq!(list.len(), 1);
    let rec = &list[0];
    assert_eq!(rec.id, 1);
    assert_eq!(rec.signed_n, -42);
    assert_eq!(rec.big_u64, u64::MAX);
    assert!((rec.score - 3.5).abs() < 1e-9);
    assert!(rec.active);
    assert_eq!(rec.name, "alice");
    assert_eq!(rec.opt, None);
    assert_eq!(rec.dec, Decimal::parse("19.99").unwrap());
    assert_eq!(rec.dec_str, "19.99");
    assert_eq!(rec.dt, CoordinatorDate::new(2026, 12, 20).unwrap());
    assert_eq!(rec.tm, CoordinatorTime::parse("12:34:56").unwrap());
    assert_eq!(
        rec.ts,
        CoordinatorDateTime::parse("2026-12-20 12:34:56").unwrap()
    );
    assert_eq!(rec.u, Uuid::parse(sample_uuid).unwrap());
    assert_eq!(rec.tags, vec!["a", "b"]);
    assert_eq!(
        rec.kv,
        BTreeMap::from([("k1".to_string(), 10), ("k2".to_string(), 20)])
    );

    // 2. QueryResult::one_as / first_as / Row::deserialize
    let one: RichRecord = client
        .query("SELECT * FROM rich")
        .await
        .unwrap()
        .one_as()
        .await
        .unwrap();
    assert_eq!(one, list[0]);

    let first: Option<RichRecord> = client
        .query("SELECT * FROM rich")
        .await
        .unwrap()
        .first_as()
        .await
        .unwrap();
    assert_eq!(first.as_ref(), Some(&list[0]));

    let raw_row = client
        .query("SELECT * FROM rich")
        .await
        .unwrap()
        .one()
        .await
        .unwrap();
    let deserialized: RichRecord = raw_row.deserialize().unwrap();
    assert_eq!(deserialized, list[0]);

    // 3. query_as / query_as_with on Session and Tx
    let sess = client.open_session(SessionOptions::default()).unwrap();
    let s_list: Vec<RichRecord> = sess
        .query_as_with(
            "SELECT * FROM rich",
            RequestOptions::default().with_param("x", 1u64),
        )
        .await
        .unwrap();
    assert_eq!(s_list.len(), 1);

    let tx = sess.begin_transaction(TxOptions::default()).await.unwrap();
    let t_list: Vec<RichRecord> = tx.query_as("SELECT * FROM rich").await.unwrap();
    assert_eq!(t_list.len(), 1);
    tx.commit().await.unwrap();
    sess.close().await.unwrap();
}
