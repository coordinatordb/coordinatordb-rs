//! Live integration tests against a real `coordinator-db` server binary.
//!
//! Locates the server via `COORDINATORDB_BINARY` (falling back to
//! `../database/target/release/coordinator-db`). Skips gracefully if no binary is present.

use std::collections::BTreeMap;
use std::fs;
use std::net::TcpListener;
use std::path::PathBuf;
use std::pin::Pin;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use bytes::Bytes;
use coordinatordb::tsv::ByteStream;
use coordinatordb::{
    Auth, BatchOptions, Client, CoordinatorDate, CoordinatorDateTime, CoordinatorTime, Decimal,
    Error, ErrorCode, Executor, Format, FromRow, Hooks, InsertData, InsertOptions, Options,
    RequestOptions, Row, ServerErrorKind, SessionOptions, SqlBuilder, SqlFragment, TxOptions, Uuid,
    Value,
};
use futures_core::Stream;

fn find_binary() -> Option<PathBuf> {
    if let Ok(p) = std::env::var("COORDINATORDB_BINARY") {
        let pb = PathBuf::from(p);
        if pb.is_file() {
            return Some(pb);
        }
    }
    let sibling = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()?
        .join("database/target/release/coordinator-db");
    if sibling.is_file() {
        return Some(sibling);
    }
    None
}

struct LiveServer {
    child: Child,
    addr: String,
    dir: PathBuf,
}

impl LiveServer {
    async fn start(users_xml: Option<&str>) -> Option<Self> {
        let bin = find_binary()?;
        let tcp_listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let tcp_port = tcp_listener.local_addr().unwrap().port();
        drop(tcp_listener);

        let http_listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let http_port = http_listener.local_addr().unwrap().port();
        drop(http_listener);

        let dir = std::env::temp_dir().join(format!("coordinatordb-rs-test-{}", Uuid::new_v4()));
        fs::create_dir_all(&dir).unwrap();

        if let Some(xml) = users_xml {
            fs::write(dir.join("users.xml"), xml).unwrap();
        }
        let cfg_path = dir.join("config.xml");
        fs::write(
            &cfg_path,
            format!(
                "<coordinator>\n  <http>\n    <enabled>true</enabled>\n    <host>127.0.0.1</host>\n    <port>{http_port}</port>\n  </http>\n</coordinator>\n"
            ),
        )
        .unwrap();

        let child = Command::new(&bin)
            .arg("serve")
            .arg("--path")
            .arg(&dir)
            .arg("--addr")
            .arg(format!("127.0.0.1:{tcp_port}"))
            .arg("--config")
            .arg(&cfg_path)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("failed spawning coordinator-db");
        let addr = format!("127.0.0.1:{http_port}");
        let srv = Self { child, addr, dir };

        let probe = Client::from_options(Options::new(&srv.addr)).unwrap();
        let deadline = Instant::now() + Duration::from_secs(15);
        while Instant::now() < deadline {
            if probe.ping().await.is_ok() {
                return Some(srv);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("coordinator-db failed to start on {}", srv.addr);
    }
}

impl Drop for LiveServer {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = fs::remove_dir_all(&self.dir);
    }
}

struct VecByteStream(Option<Bytes>);
impl Stream for VecByteStream {
    type Item = coordinatordb::Result<Bytes>;
    fn poll_next(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Poll::Ready(self.0.take().map(Ok))
    }
}

#[tokio::test]
async fn live_roundtrip_types_binary_params_streaming_batches_sessions_and_tx() {
    let Some(srv) = LiveServer::start(None).await else {
        eprintln!("skipping live integration test (no coordinator-db binary found)");
        return;
    };

    let client = Client::connect(&format!("coordinatordb://{}/default", srv.addr)).unwrap();
    let ping = client.ping().await.unwrap();
    assert!(ping.ok);
    assert_eq!(ping.message, "Ok.");
    assert!(ping.endpoint.contains(&srv.addr));

    let ver = client.version().await.unwrap();
    assert!(!ver.is_empty(), "version should be non-empty");
    let conns = client
        .with_read_only(true)
        .query("SELECT * FROM system.client_connections")
        .await
        .unwrap()
        .all()
        .await
        .unwrap();
    assert!(
        !conns.is_empty(),
        "system.client_connections should be non-empty"
    );

    // 1. Round-trip rich types + special floats + high-precision Decimal + Int128/UInt128 + composites
    let ddl = client
        .exec(
            "CREATE TABLE all_types (
                id UInt64,
                flag Bool,
                i64 Int64,
                u64 UInt64,
                i128 Int128,
                u128 UInt128,
                f64 Float64,
                dec Decimal(38, 10),
                txt String,
                opt Nullable(String),
                dt Date,
                ts DateTime('UTC'),
                u UUID,
                arr Array(String),
                mp Map(String, Int64)
            ) ORDER BY id",
        )
        .await
        .unwrap();
    assert_eq!(ddl.http_status, 200);
    assert_eq!(ddl.endpoint, format!("http://{}", srv.addr));

    let sample_uuid = Uuid::parse("550e8400-e29b-41d4-a716-446655440000").unwrap();
    let big_dec = Decimal::parse("12345678901234567890123456.1234567891").unwrap();
    client
        .exec_with(
            "INSERT INTO all_types VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            RequestOptions::default().with_args([
                Value::Uint(1),
                Value::Bool(true),
                Value::Int(-42),
                Value::Uint(u64::MAX),
                Value::Int128(170_141_183_460_469_231_731_687_303_715_884_105_727),
                Value::Uint128(340_282_366_920_938_463_463_374_607_431_768_211_455),
                Value::Float64(f64::INFINITY),
                Value::Decimal(big_dec.clone()),
                Value::from("it's\ta\\line\nwith \\N"),
                Value::Null,
                Value::Date(CoordinatorDate::new(2026, 12, 20).unwrap()),
                Value::DateTime(CoordinatorDateTime::parse("2026-12-20 12:34:56").unwrap()),
                Value::Uuid(sample_uuid),
                Value::Array(vec![Value::from("a"), Value::from("it's")]),
                Value::Map(vec![
                    (Value::from("k1"), Value::Int(10)),
                    (Value::from("k2"), Value::Int(20)),
                ]),
            ]),
        )
        .await
        .unwrap();

    let qr = client
        .with_read_only(true)
        .query_with(
            "SELECT * FROM all_types WHERE id = {id:UInt64}",
            RequestOptions::default().with_param("id", 1u64),
        )
        .await
        .unwrap();
    assert_eq!(qr.meta().http_status, 200);
    assert_eq!(qr.meta().endpoint, format!("http://{}", srv.addr));
    let r = qr.one().await.unwrap();
    assert!(r.get_by_name::<bool>("flag").unwrap());
    assert_eq!(r.get_by_name::<i64>("i64").unwrap(), -42);
    assert_eq!(r.get_by_name::<u64>("u64").unwrap(), u64::MAX);
    assert_eq!(
        r.get_by_name::<i128>("i128").unwrap(),
        170_141_183_460_469_231_731_687_303_715_884_105_727
    );
    assert_eq!(
        r.get_by_name::<u128>("u128").unwrap(),
        340_282_366_920_938_463_463_374_607_431_768_211_455
    );
    assert!(r.get_by_name::<f64>("f64").unwrap().is_infinite());
    assert_eq!(r.get_by_name::<Decimal>("dec").unwrap(), big_dec);
    assert_eq!(
        r.get_by_name::<String>("txt").unwrap(),
        "it's\ta\\line\nwith \\N"
    );
    assert_eq!(r.get_by_name::<Option<String>>("opt").unwrap(), None);
    assert_eq!(
        r.get_by_name::<CoordinatorDate>("dt").unwrap(),
        CoordinatorDate::new(2026, 12, 20).unwrap()
    );
    assert_eq!(r.get_by_name::<Uuid>("u").unwrap(), sample_uuid);
    assert_eq!(
        r.get_value_by_name("arr").unwrap(),
        &Value::Array(vec![Value::from("a"), Value::from("it's")])
    );

    // 2. Lossless arbitrary binary bytes (0x00, 0xFF, 0xFE, \r, \n) via scoped with_raw_strings(true)
    client
        .exec("CREATE TABLE bin_tbl (id UInt64, data String) ORDER BY id")
        .await
        .unwrap();
    let raw_bin = vec![0x00, 0xff, 0xfe, b'\r', b'\n', b'\t', b'\\', 0x01];
    client
        .exec_with(
            "INSERT INTO bin_tbl VALUES (?, ?)",
            RequestOptions::default().with_args([Value::Uint(1), Value::Bytes(raw_bin.clone())]),
        )
        .await
        .unwrap();
    let bin_row = client
        .with_raw_strings(true)
        .with_read_only(true)
        .query("SELECT data FROM bin_tbl WHERE id = 1")
        .await
        .unwrap()
        .one()
        .await
        .unwrap();
    assert_eq!(bin_row.get_raw_bytes(0).unwrap(), Some(raw_bin.as_slice()));
    assert_eq!(bin_row.get::<Vec<u8>>(0).unwrap(), raw_bin);

    // 3. Streaming 10,000-row Batch (SQLValues) + Parquet export & re-import via insert_with
    client
        .exec("CREATE TABLE batch_tbl (id UInt64, label String) ORDER BY id")
        .await
        .unwrap();
    let mut batch = client
        .batch(
            "batch_tbl",
            BatchOptions::default().with_columns(["id", "label"]),
        )
        .unwrap();
    for i in 1u64..=10_000 {
        let lbl = match i {
            1 => "",
            2 => "NULL",
            3 => "\\N",
            _ => "ok",
        };
        batch
            .append(&[Value::Uint(i), Value::from(lbl)])
            .await
            .unwrap();
    }
    let ins_res = batch.send().await.unwrap();
    assert_eq!(ins_res.rows_sent, 10_000);
    assert!(ins_res.batches >= 1);
    assert_eq!(ins_res.endpoint, format!("http://{}", srv.addr));

    let count: u64 = client
        .query("SELECT count() FROM batch_tbl")
        .await
        .unwrap()
        .scalar()
        .await
        .unwrap();
    assert_eq!(count, 10_000);

    // Verify empty string, "NULL", and "\N" stayed literal strings (not NULL)
    let edge_labels: Vec<String> = client
        .query("SELECT id, label FROM batch_tbl WHERE id <= 3 ORDER BY id")
        .await
        .unwrap()
        .column("label")
        .await
        .unwrap();
    assert_eq!(edge_labels, vec!["", "NULL", "\\N"]);

    // Export Parquet and re-import into a fresh table via insert_with
    let parquet_bytes = client
        .with_read_only(true)
        .export(
            "SELECT id, label FROM batch_tbl WHERE id <= 50 ORDER BY id",
            Format::Parquet,
        )
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert!(parquet_bytes.starts_with(b"PAR1"), "valid Parquet magic");

    client
        .exec("CREATE TABLE batch_tbl_copy (id UInt64, label String) ORDER BY id")
        .await
        .unwrap();
    let body: ByteStream = Box::pin(VecByteStream(Some(Bytes::from(parquet_bytes))));
    client
        .insert_with(
            "batch_tbl_copy",
            body,
            InsertOptions::default()
                .with_columns(["id", "label"])
                .with_format(Format::Parquet),
        )
        .await
        .unwrap();
    let copy_count: u64 = client
        .query("SELECT count() FROM batch_tbl_copy")
        .await
        .unwrap()
        .scalar()
        .await
        .unwrap();
    assert_eq!(copy_count, 50);

    // 4. Stateful Session (TEMP TABLE + early cursor close before session.close())
    let sess = client.open_session(SessionOptions::default()).unwrap();
    sess.exec("CREATE TEMPORARY TABLE scratch (k UInt64)")
        .await
        .unwrap();
    sess.exec("INSERT INTO scratch VALUES (10), (20), (30)")
        .await
        .unwrap();
    let mut cursor = sess
        .query("SELECT k FROM scratch ORDER BY k")
        .await
        .unwrap();
    let first = cursor.next_row().await.unwrap().unwrap();
    assert_eq!(first.get::<u64>(0).unwrap(), 10);
    assert!(matches!(
        sess.exec("SELECT 1").await.unwrap_err(),
        Error::SessionBusy
    ));
    cursor.close().await;
    let sum: u64 = sess
        .query("SELECT sum(k) FROM scratch")
        .await
        .unwrap()
        .scalar()
        .await
        .unwrap();
    assert_eq!(sum, 60);
    sess.close().await.unwrap();

    // 5. Interactive MVCC Transaction with scoped savepoint, read-your-own-writes, and rollback
    client
        .exec("CREATE TABLE tx_tbl (id UInt64, v String) ORDER BY id")
        .await
        .unwrap();
    client
        .transaction(TxOptions::default(), |tx| async move {
            assert!(tx.in_transaction());
            tx.exec("INSERT INTO tx_tbl VALUES (1, 'committed')")
                .await?;
            let sp_err: coordinatordb::Result<()> = tx
                .with_savepoint("sp1", |tx| async move {
                    tx.exec("INSERT INTO tx_tbl VALUES (2, 'rolled_back')")
                        .await?;
                    let mid: u64 = tx
                        .query("SELECT count() FROM tx_tbl")
                        .await?
                        .scalar()
                        .await?;
                    assert_eq!(mid, 2);
                    Err(Error::Protocol("rollback savepoint".to_string()))
                })
                .await;
            assert!(sp_err.is_err());
            let after: u64 = tx
                .query("SELECT count() FROM tx_tbl")
                .await?
                .scalar()
                .await?;
            assert_eq!(after, 1);
            Ok(())
        })
        .await
        .unwrap();

    let tx_count: u64 = client
        .query("SELECT count() FROM tx_tbl")
        .await
        .unwrap()
        .scalar()
        .await
        .unwrap();
    assert_eq!(tx_count, 1);

    // 6. Multi-endpoint failover (unreachable node1 -> live node2)
    let failover_dsn = format!("coordinatordb://127.0.0.1:1,{}/default", srv.addr);
    let fo_client = Client::connect(&failover_dsn).unwrap();
    let fo_ping = fo_client.ping().await.unwrap();
    assert!(fo_ping.ok);
    assert_eq!(fo_ping.message, "Ok.");
    assert!(fo_ping.endpoint.contains(&srv.addr));
    let one: u64 = fo_client
        .query("SELECT 1")
        .await
        .unwrap()
        .scalar()
        .await
        .unwrap();
    assert_eq!(one, 1);

    // 7. Structured engine error code + ServerErrorKind matching
    let err = client
        .exec("SELECT * FROM definitely_missing_table_xyz")
        .await
        .unwrap_err();
    assert!(err.is_code(ErrorCode::UNKNOWN_TABLE));
    assert!(err.is_sql());
    assert_eq!(err.server_kind(), Some(ServerErrorKind::Sql));
}

#[tokio::test]
async fn live_http_basic_auth_with_users_xml() {
    let users_xml = r#"<coordinator>
  <users>
    <user>
      <name>analyst</name>
      <password_sha256>011fa0fa0fde4c9eeba1a92befbcf4d59cc9ffbf330bcba19469fcb3f972444a</password_sha256>
      <admin>true</admin>
    </user>
  </users>
</coordinator>
"#;
    let Some(srv) = LiveServer::start(Some(users_xml)).await else {
        return;
    };

    // Wrong credentials -> 401 AUTHENTICATION_FAILED (5008) -> ServerErrorKind::Authentication
    let mut bad_opts = Options::new(&srv.addr);
    bad_opts.auth = Auth::new("analyst", "wrong");
    let bad_client = Client::from_options(bad_opts).unwrap();
    let err = bad_client.ping().await.unwrap_err();
    assert!(err.is_code(ErrorCode::AUTHENTICATION_FAILED));
    assert!(err.is_authentication());
    assert_eq!(err.server_kind(), Some(ServerErrorKind::Authentication));
    assert_eq!(err.as_server().unwrap().http_status, 401);

    // Anonymous query -> 401 AUTHENTICATION_REQUIRED (5007) -> ServerErrorKind::Authentication
    let anon_client = Client::from_options(Options::new(&srv.addr)).unwrap();
    let anon_err = anon_client.query("SELECT 1").await.unwrap_err();
    assert!(anon_err.is_code(ErrorCode::AUTHENTICATION_REQUIRED));
    assert!(anon_err.is_authentication());
    assert_eq!(anon_err.as_server().unwrap().http_status, 401);

    // Valid credentials -> ping & query succeed
    let mut good_opts = Options::new(&srv.addr);
    good_opts.auth = Auth::new("analyst", "s3cr3t-rs-pass!");
    let good_client = Client::from_options(good_opts).unwrap();
    let good_ping = good_client.ping().await.unwrap();
    assert!(good_ping.ok);
    let user: String = good_client
        .with_read_only(true)
        .query("SELECT current_user()")
        .await
        .unwrap()
        .scalar()
        .await
        .unwrap();
    assert_eq!(user, "analyst");
}

fn free_closed_addr() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    drop(listener);
    addr
}

fn assert_read_only_server_err(err: Error, ctx: &str) {
    assert!(
        err.is_code(ErrorCode::READ_ONLY),
        "{ctx}: expected ErrorCode::READ_ONLY (1017), got {err:?}"
    );
    assert!(
        err.is_permission(),
        "{ctx}: expected is_permission() == true, got {err:?}"
    );
    assert_eq!(
        err.as_server().unwrap().http_status,
        403,
        "{ctx}: expected HTTP 403, got {err:?}"
    );
}

#[tokio::test]
async fn live_scenario1_ping_and_multi_node_failover_all_operations() {
    let Some(srv) = LiveServer::start(None).await else {
        return;
    };
    let dead = free_closed_addr();

    let direct = Client::from_options(Options::new(&srv.addr)).unwrap();
    let p1 = direct.ping().await.unwrap();
    assert!(p1.ok);
    assert_eq!(p1.message, "Ok.");
    assert_eq!(p1.endpoint, format!("http://{}", srv.addr));

    direct
        .exec("CREATE TABLE fo_tbl (id UInt64, src String) ORDER BY id")
        .await
        .unwrap();

    let dsn = format!("coordinatordb://{dead},{}/default", srv.addr);

    // 1. ping failover
    let c_ping = Client::connect(&dsn).unwrap();
    let fp = c_ping.ping().await.unwrap();
    assert_eq!(fp.endpoint, format!("http://{}", srv.addr));

    // 2. query failover
    let c_query = Client::connect(&dsn).unwrap();
    let one: u64 = c_query
        .query("SELECT 1")
        .await
        .unwrap()
        .scalar()
        .await
        .unwrap();
    assert_eq!(one, 1);

    // 3. exec pre-connect failover
    let c_exec = Client::connect(&dsn).unwrap();
    c_exec
        .exec("INSERT INTO fo_tbl VALUES (1, 'exec')")
        .await
        .unwrap();

    // 4. raw insert pre-connect failover
    let c_stream = Client::connect(&dsn).unwrap();
    let tsv_payload = Bytes::from_static(b"2\tinsert_stream\n3\tinsert_stream2\n");
    let body: ByteStream = Box::pin(VecByteStream(Some(tsv_payload)));
    c_stream
        .insert_with(
            "fo_tbl",
            body,
            InsertOptions::default()
                .with_columns(["id", "src"])
                .with_format(Format::Tsv),
        )
        .await
        .unwrap();

    // 5. batch pre-connect failover
    let c_batch = Client::connect(&dsn).unwrap();
    let mut batch = c_batch
        .batch(
            "fo_tbl",
            BatchOptions::default().with_columns(["id", "src"]),
        )
        .unwrap();
    batch
        .append(&[Value::Uint(4), Value::from("batch")])
        .await
        .unwrap();
    batch
        .append(&[Value::Uint(5), Value::from("batch2")])
        .await
        .unwrap();
    let res = batch.send().await.unwrap();
    assert_eq!(res.rows_sent, 2);
    assert_eq!(res.endpoint, format!("http://{}", srv.addr));

    let cnt: u64 = direct
        .query("SELECT count() FROM fo_tbl")
        .await
        .unwrap()
        .scalar()
        .await
        .unwrap();
    assert_eq!(cnt, 5);
}

#[tokio::test]
async fn live_scenario2_read_only_enforcement_across_options_query_session_and_tx() {
    let Some(srv) = LiveServer::start(None).await else {
        return;
    };
    let rw = Client::connect(&format!("coordinatordb://{}/default", srv.addr)).unwrap();
    rw.exec("CREATE TABLE ro_guard (id UInt64, v String) ORDER BY id")
        .await
        .unwrap();
    rw.insert("ro_guard", vec![vec![Value::Uint(1), Value::from("seed")]])
        .await
        .unwrap();

    // A. Client with with_read_only(true)
    let ro = rw.with_read_only(true);
    let cnt: u64 = ro
        .query("SELECT count() FROM ro_guard")
        .await
        .unwrap()
        .scalar()
        .await
        .unwrap();
    assert_eq!(cnt, 1);
    assert_read_only_server_err(
        ro.exec("CREATE TABLE ro_blocked1 (id UInt64) ORDER BY id")
            .await
            .unwrap_err(),
        "with_read_only CREATE TABLE",
    );
    assert_read_only_server_err(
        ro.exec("INSERT INTO ro_guard VALUES (2, 'bad')")
            .await
            .unwrap_err(),
        "with_read_only INSERT",
    );
    assert_read_only_server_err(
        ro.exec("DROP TABLE ro_guard").await.unwrap_err(),
        "with_read_only DROP TABLE",
    );
    assert_read_only_server_err(
        ro.query("INSERT INTO ro_guard VALUES (2, 'ret') RETURNING id")
            .await
            .unwrap_err(),
        "with_read_only INSERT RETURNING",
    );
    assert!(ro.batch("ro_guard", BatchOptions::default()).is_err());
    assert!(ro
        .insert("ro_guard", vec![vec![Value::Uint(2), Value::from("bad")]])
        .await
        .is_err());

    // B. Per-request RequestOptions::read_only(true) on a read-write client
    let cnt2: u64 = rw
        .query_with(
            "SELECT count() FROM ro_guard",
            RequestOptions::default().read_only(true),
        )
        .await
        .unwrap()
        .scalar()
        .await
        .unwrap();
    assert_eq!(cnt2, 1);
    assert_read_only_server_err(
        rw.exec_with(
            "INSERT INTO ro_guard VALUES (3, 'bad')",
            RequestOptions::default().read_only(true),
        )
        .await
        .unwrap_err(),
        "RequestOptions.read_only INSERT",
    );

    // C. Read-only Session
    let ro_sess = ro.open_session(SessionOptions::default()).unwrap();
    let scnt: u64 = ro_sess
        .query("SELECT count() FROM ro_guard")
        .await
        .unwrap()
        .scalar()
        .await
        .unwrap();
    assert_eq!(scnt, 1);
    assert_read_only_server_err(
        ro_sess
            .exec("INSERT INTO ro_guard VALUES (4, 'bad')")
            .await
            .unwrap_err(),
        "Session read_only INSERT",
    );
    assert!(ro_sess.batch("ro_guard", BatchOptions::default()).is_err());
    ro_sess.close().await.unwrap();

    // D. Read-only Tx
    rw.transaction(TxOptions::default().read_only(true), |tx| async move {
        let tcnt: u64 = tx
            .query("SELECT count() FROM ro_guard")
            .await?
            .scalar()
            .await?;
        assert_eq!(tcnt, 1);
        assert_read_only_server_err(
            tx.exec("INSERT INTO ro_guard VALUES (5, 'bad')")
                .await
                .unwrap_err(),
            "TxOptions.read_only INSERT",
        );
        assert!(tx.batch("ro_guard", BatchOptions::default()).is_err());
        Ok(())
    })
    .await
    .unwrap();

    // ro.transaction inherits read_only=true
    let ro_tx_cnt: u64 = ro
        .transaction(TxOptions::default(), |tx| async move {
            let c: u64 = tx
                .query("SELECT count() FROM ro_guard")
                .await?
                .scalar()
                .await?;
            assert_read_only_server_err(
                tx.exec("INSERT INTO ro_guard VALUES (6, 'bad')")
                    .await
                    .unwrap_err(),
                "ro_client.transaction INSERT",
            );
            Ok(c)
        })
        .await
        .unwrap();
    assert_eq!(ro_tx_cnt, 1);
    let final_cnt: u64 = rw
        .query("SELECT count() FROM ro_guard")
        .await
        .unwrap()
        .scalar()
        .await
        .unwrap();
    assert_eq!(final_cnt, 1);
}

#[tokio::test]
async fn live_scenario3_full_data_types_roundtrip_and_from_value_ergonomics() {
    let Some(srv) = LiveServer::start(None).await else {
        return;
    };
    let client = Client::connect(&format!("coordinatordb://{}/default", srv.addr)).unwrap();

    client
        .exec(
            "CREATE TABLE full_types (
                id UInt64,
                c_i8 Int8,
                c_i16 Int16,
                c_i32 Int32,
                c_i64 Int64,
                c_u8 UInt8,
                c_u16 UInt16,
                c_u32 UInt32,
                c_u64 UInt64,
                c_i128 Int128,
                c_u128 UInt128,
                c_i256 Int256,
                c_u256 UInt256,
                c_f32 Float32,
                c_f64_nan Float64,
                c_f64_pinf Float64,
                c_f64_ninf Float64,
                c_dec12 Decimal(12, 2),
                c_dec38 Decimal(38, 10),
                c_bool Bool,
                c_str String,
                c_bin String,
                c_opt Nullable(String),
                c_fixed FixedString(8),
                c_date Date,
                c_date32_pre Date32,
                c_date32_post Date32,
                c_time Time,
                c_time64 Time64(6),
                c_dt DateTime('UTC'),
                c_dt64 DateTime64(6, 'UTC'),
                c_uuid UUID,
                c_ipv4 IPv4,
                c_ipv6 IPv6,
                c_enum Enum8('alpha' = 1, 'beta' = 2),
                c_arr Array(String),
                c_arr_bytes Array(String),
                c_map Map(String, Int64),
                c_json JSON
            ) ORDER BY id",
        )
        .await
        .unwrap();

    let tricky_str = "empty:\tline\nret\rbs\\sq'lit\\N🚀日本語";
    let raw_bin = vec![0x00, 0xff, 0xfe, 0x7f, b'\t', b'\n', b'\r', b'\\', b'\''];
    let sample_uuid = Uuid::parse("123e4567-e89b-12d3-a456-426614174000").unwrap();
    let dec12 = Decimal::parse("9876543210.25").unwrap();
    let dec38 = Decimal::parse("-12345678901234567890123456.1234567891").unwrap();
    let i256_str = "-57896044618658097711785492504343953926634992332820282019728792003956564819967";
    let u256_str = "115792089237316195423570985008687907853269984665640564039457584007913129639935";

    client
        .exec_with(
            "INSERT INTO full_types VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            RequestOptions::default().with_args([
                Value::Uint(1),
                Value::from(-128i8),
                Value::from(-32768i16),
                Value::from(-2_147_483_648i32),
                Value::Int(i64::MIN),
                Value::from(255u8),
                Value::from(65535u16),
                Value::from(4_294_967_295u32),
                Value::Uint(u64::MAX),
                Value::Int128(-170_141_183_460_469_231_731_687_303_715_884_105_727),
                Value::Uint128(340_282_366_920_938_463_463_374_607_431_768_211_455),
                Value::BigInt(i256_str.to_string()),
                Value::BigInt(u256_str.to_string()),
                Value::Float32(0.1f32),
                Value::Float64(f64::NAN),
                Value::Float64(f64::INFINITY),
                Value::Float64(f64::NEG_INFINITY),
                Value::Decimal(dec12.clone()),
                Value::Decimal(dec38.clone()),
                Value::Bool(true),
                Value::from(tricky_str),
                Value::Bytes(raw_bin.clone()),
                Value::Null,
                Value::from("abc"),
                Value::Date(CoordinatorDate::new(2026, 12, 20).unwrap()),
                Value::Date(CoordinatorDate::new(1950, 5, 15).unwrap()),
                Value::Date(CoordinatorDate::new(2200, 1, 1).unwrap()),
                Value::Time(CoordinatorTime::parse("-12:30:45").unwrap()),
                Value::Time(CoordinatorTime::parse("12:34:56.123456").unwrap()),
                Value::DateTime(CoordinatorDateTime::parse("2026-12-20 12:34:56").unwrap()),
                Value::DateTime(CoordinatorDateTime::parse("2026-12-20 12:34:56.654321").unwrap()),
                Value::Uuid(sample_uuid),
                Value::from("192.168.10.42"),
                Value::from("2001:db8::1"),
                Value::from("beta"),
                Value::Array(vec![Value::from(""), Value::from("it's"), Value::from("\\N")]),
                Value::Array(vec![
                    Value::Bytes(b"hello".to_vec()),
                    Value::Bytes(vec![0x00, 0xff, 0xfe]),
                ]),
                Value::Map(vec![
                    (Value::from("a'b"), Value::Int(-7)),
                    (Value::from("k2"), Value::Int(99)),
                ]),
                Value::Json(r#"{"active":true,"n":42}"#.to_string()),
            ]),
        )
        .await
        .unwrap();

    let r = client
        .with_read_only(true)
        .query("SELECT * FROM full_types WHERE id = 1")
        .await
        .unwrap()
        .one()
        .await
        .unwrap();
    assert_eq!(r.get_by_name::<i8>("c_i8").unwrap(), -128);
    assert_eq!(r.get_by_name::<i16>("c_i16").unwrap(), -32768);
    assert_eq!(r.get_by_name::<i32>("c_i32").unwrap(), -2_147_483_648);
    assert_eq!(r.get_by_name::<i64>("c_i64").unwrap(), i64::MIN);
    assert_eq!(r.get_by_name::<u8>("c_u8").unwrap(), 255);
    assert_eq!(r.get_by_name::<u16>("c_u16").unwrap(), 65535);
    assert_eq!(r.get_by_name::<u32>("c_u32").unwrap(), 4_294_967_295);
    assert_eq!(r.get_by_name::<u64>("c_u64").unwrap(), u64::MAX);
    assert_eq!(
        r.get_by_name::<i128>("c_i128").unwrap(),
        -170_141_183_460_469_231_731_687_303_715_884_105_727
    );
    assert_eq!(
        r.get_by_name::<u128>("c_u128").unwrap(),
        340_282_366_920_938_463_463_374_607_431_768_211_455
    );
    assert_eq!(r.get_by_name::<String>("c_i256").unwrap(), i256_str);
    assert_eq!(r.get_by_name::<String>("c_u256").unwrap(), u256_str);
    assert_eq!(r.get_by_name::<f32>("c_f32").unwrap(), 0.1f32);
    assert!(r.get_by_name::<f64>("c_f64_nan").unwrap().is_nan());
    assert_eq!(r.get_by_name::<f64>("c_f64_pinf").unwrap(), f64::INFINITY);
    assert_eq!(
        r.get_by_name::<f64>("c_f64_ninf").unwrap(),
        f64::NEG_INFINITY
    );
    assert_eq!(r.get_by_name::<Decimal>("c_dec12").unwrap(), dec12);
    assert_eq!(r.get_by_name::<Decimal>("c_dec38").unwrap(), dec38);
    assert!(r.get_by_name::<bool>("c_bool").unwrap());
    assert_eq!(r.get_by_name::<String>("c_str").unwrap(), tricky_str);
    assert_eq!(r.get_by_name::<Vec<u8>>("c_bin").unwrap(), raw_bin);
    assert_eq!(r.get_by_name::<Option<String>>("c_opt").unwrap(), None);
    assert_eq!(
        r.get_by_name::<Vec<u8>>("c_fixed").unwrap(),
        b"abc\0\0\0\0\0".to_vec()
    );
    assert_eq!(
        r.get_by_name::<CoordinatorDate>("c_date").unwrap(),
        CoordinatorDate::new(2026, 12, 20).unwrap()
    );
    assert_eq!(
        r.get_by_name::<CoordinatorDate>("c_date32_pre").unwrap(),
        CoordinatorDate::new(1950, 5, 15).unwrap()
    );
    assert_eq!(
        r.get_by_name::<CoordinatorDate>("c_date32_post").unwrap(),
        CoordinatorDate::new(2200, 1, 1).unwrap()
    );
    assert_eq!(
        r.get_by_name::<CoordinatorTime>("c_time").unwrap(),
        CoordinatorTime::parse("-12:30:45").unwrap()
    );
    assert_eq!(
        r.get_by_name::<CoordinatorTime>("c_time64").unwrap(),
        CoordinatorTime::parse("12:34:56.123456").unwrap()
    );
    assert_eq!(
        r.get_by_name::<CoordinatorDateTime>("c_dt").unwrap(),
        CoordinatorDateTime::parse("2026-12-20 12:34:56").unwrap()
    );
    assert_eq!(
        r.get_by_name::<CoordinatorDateTime>("c_dt64").unwrap(),
        CoordinatorDateTime::parse("2026-12-20 12:34:56.654321").unwrap()
    );
    assert_eq!(r.get_by_name::<Uuid>("c_uuid").unwrap(), sample_uuid);
    assert_eq!(r.get_by_name::<String>("c_ipv4").unwrap(), "192.168.10.42");
    assert_eq!(r.get_by_name::<String>("c_ipv6").unwrap(), "2001:db8::1");
    assert_eq!(r.get_by_name::<String>("c_enum").unwrap(), "beta");

    let raw_client = client.with_raw_strings(true).with_read_only(true);
    let raw_row = raw_client
        .query("SELECT c_arr_bytes FROM full_types WHERE id = 1")
        .await
        .unwrap()
        .one()
        .await
        .unwrap();
    assert_eq!(
        raw_row.get_value(0).unwrap(),
        &Value::Array(vec![
            Value::Bytes(b"hello".to_vec()),
            Value::Bytes(vec![0x00, 0xff, 0xfe]),
        ])
    );

    // FORMAT tsv batch with non-UTF-8 Value::Bytes inside composites
    client
        .exec(
            "CREATE TABLE tsv_comp_bytes (
                id UInt64,
                arr Array(String),
                mp Map(String, Int64),
                tup Tuple(String, Int64)
            ) ORDER BY id",
        )
        .await
        .unwrap();
    let mut tb = client
        .batch(
            "tsv_comp_bytes",
            BatchOptions::default()
                .with_columns(["id", "arr", "mp", "tup"])
                .with_format(Format::Tsv),
        )
        .unwrap();
    let non_utf8_elem = vec![0x00, 0xff, 0xfe, b'\'', b'\\', b'\t', b'\n'];
    tb.append(&[
        Value::Uint(1),
        Value::Array(vec![
            Value::Bytes(non_utf8_elem.clone()),
            Value::Bytes(b"abc".to_vec()),
        ]),
        Value::Map(vec![(Value::Bytes(b"k'1".to_vec()), Value::Int(7))]),
        Value::Tuple(vec![Value::Bytes(b"t'1".to_vec()), Value::Int(-9)]),
    ])
    .await
    .unwrap();
    assert_eq!(tb.send().await.unwrap().rows_sent, 1);
    let tb_row = raw_client
        .query("SELECT arr, mp, tup FROM tsv_comp_bytes WHERE id = 1")
        .await
        .unwrap()
        .one()
        .await
        .unwrap();
    assert_eq!(
        tb_row.get_value(0).unwrap(),
        &Value::Array(vec![
            Value::Bytes(non_utf8_elem),
            Value::Bytes(b"abc".to_vec()),
        ])
    );
}

#[tokio::test]
async fn live_scenario4_params_batches_formats_and_large_stream_early_drop() {
    let Some(srv) = LiveServer::start(None).await else {
        return;
    };
    let client = Client::connect(&format!("coordinatordb://{}/default", srv.addr)).unwrap();

    // 1. Named & positional params
    let param_row = client
        .with_read_only(true)
        .query_with(
            "SELECT {n:Int64} AS n, {opt:Nullable(String)} AS opt, {arr:Array(String)} AS arr, :raw_lit AS raw_lit",
            RequestOptions::default()
                .with_param("n", -123i64)
                .with_param("opt", Value::Null)
                .with_param(
                    "arr",
                    Value::Array(vec![Value::Bytes(b"hello".to_vec()), Value::from("it's")]),
                )
                .with_param("raw_lit", "\\N"),
        )
        .await
        .unwrap()
        .one()
        .await
        .unwrap();
    assert_eq!(param_row.get_by_name::<i64>("n").unwrap(), -123);
    assert_eq!(
        param_row.get_by_name::<Option<String>>("opt").unwrap(),
        None
    );
    assert_eq!(param_row.get_by_name::<String>("raw_lit").unwrap(), "\\N");

    // 2. export / save_to + InsertData::from_file / insert_with round-trip across 6 formats
    client
        .exec("CREATE TABLE fmt_src (id UInt64, name String, score Int64) ORDER BY id")
        .await
        .unwrap();
    client
        .exec("INSERT INTO fmt_src VALUES (1, 'alice', 100), (2, 'bob', -50), (3, 'carol', 250)")
        .await
        .unwrap();

    for (idx, fmt) in [
        Format::Parquet,
        Format::CsvWithColumnNames,
        Format::JsonLines,
        Format::TsvWithColumnNamesAndTypes,
        Format::ArrowStream,
        Format::Xlsx,
    ]
    .into_iter()
    .enumerate()
    {
        let dst = format!("fmt_dst_{idx}");
        client
            .exec(&format!(
                "CREATE TABLE {dst} (id UInt64, name String, score Int64) ORDER BY id"
            ))
            .await
            .unwrap();

        if idx == 0 {
            // Test save_to + InsertData::from_file end-to-end!
            let tmp_path = srv.dir.join("export_roundtrip.parquet");
            let exp = client
                .with_read_only(true)
                .export("SELECT * FROM fmt_src ORDER BY id", fmt)
                .await
                .unwrap();
            let written = exp.save_to(&tmp_path).await.unwrap();
            assert!(written > 0);
            client
                .insert_with(
                    &dst,
                    InsertData::from_file(&tmp_path).await.unwrap(),
                    InsertOptions::default()
                        .with_columns(["id", "name", "score"])
                        .with_format(fmt),
                )
                .await
                .unwrap();
        } else {
            let exported = client
                .with_read_only(true)
                .export("SELECT id, name, score FROM fmt_src ORDER BY id", fmt)
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap();
            assert!(!exported.is_empty());
            client
                .insert_with(
                    &dst,
                    exported,
                    InsertOptions::default()
                        .with_columns(["id", "name", "score"])
                        .with_format(fmt),
                )
                .await
                .unwrap();
        }

        let dst_rows = client
            .query(&format!("SELECT id, name, score FROM {dst} ORDER BY id"))
            .await
            .unwrap()
            .all()
            .await
            .unwrap();
        assert_eq!(dst_rows.len(), 3, "row count mismatch for format {fmt}");
        assert_eq!(dst_rows[0].get_by_name::<String>("name").unwrap(), "alice");
        assert_eq!(dst_rows[1].get_by_name::<i64>("score").unwrap(), -50);
        assert_eq!(dst_rows[2].get_by_name::<u64>("id").unwrap(), 3);
    }

    // 3. QueryResult rejects non-TSV and headerless TSV cleanly
    for bad_sql in [
        "SELECT 1 AS a FORMAT tsv",
        "SELECT 1 AS a FORMAT json_lines",
        "SELECT 1 AS a FORMAT csv",
        "SELECT 1 AS a FORMAT parquet",
        "SELECT 1 AS a FORMAT table",
    ] {
        let err = client.query(bad_sql).await.unwrap_err();
        assert!(matches!(err, Error::Protocol(_)));
    }

    // 4. Streaming 25,000 rows with early close & early drop
    client
        .exec("CREATE TABLE big_stream (id UInt64, pad String) ORDER BY id")
        .await
        .unwrap();
    let mut big_batch = client
        .batch(
            "big_stream",
            BatchOptions::default().with_columns(["id", "pad"]),
        )
        .unwrap();
    let pad = "x".repeat(40);
    for i in 1u64..=25_000 {
        big_batch
            .append(&[Value::Uint(i), Value::from(pad.as_str())])
            .await
            .unwrap();
    }
    assert_eq!(big_batch.send().await.unwrap().rows_sent, 25_000);

    let mut cur1 = client
        .query("SELECT id, pad FROM big_stream ORDER BY id")
        .await
        .unwrap();
    for expected in 1u64..=5 {
        let row = cur1.next_row().await.unwrap().unwrap();
        assert_eq!(row.get::<u64>(0).unwrap(), expected);
    }
    cur1.close().await;
    let total_big: u64 = client
        .query("SELECT count() FROM big_stream")
        .await
        .unwrap()
        .scalar()
        .await
        .unwrap();
    assert_eq!(total_big, 25_000);

    {
        let mut cur2 = client
            .query("SELECT id, pad FROM big_stream ORDER BY id")
            .await
            .unwrap();
        let row = cur2.next_row().await.unwrap().unwrap();
        assert_eq!(row.get::<u64>(0).unwrap(), 1);
    }
    let quick: u64 = client
        .query("SELECT 42")
        .await
        .unwrap()
        .scalar()
        .await
        .unwrap();
    assert_eq!(quick, 42);
}

#[tokio::test]
async fn live_scenario5_variant3_scoped_client_executor_sessions_tx_hooks_and_conflict_retry() {
    let Some(srv) = LiveServer::start(None).await else {
        return;
    };

    let before_count = Arc::new(AtomicUsize::new(0));
    let after_count = Arc::new(AtomicUsize::new(0));
    let bc = Arc::clone(&before_count);
    let ac = Arc::clone(&after_count);

    let root = Client::connect(&format!("coordinatordb://{}/default", srv.addr)).unwrap();
    let client = root.with_hook(
        Hooks::new()
            .on_before_request(move |_| {
                bc.fetch_add(1, Ordering::SeqCst);
            })
            .on_after_response(move |_| {
                ac.fetch_add(1, Ordering::SeqCst);
            }),
    );

    // 1. Database creation + scoped with_database()
    client
        .exec("CREATE DATABASE IF NOT EXISTS analytics_v2")
        .await
        .unwrap();
    let dbs: Vec<String> = client
        .with_read_only(true)
        .query("SHOW DATABASES")
        .await
        .unwrap()
        .column(0)
        .await
        .unwrap();
    assert!(dbs.iter().any(|d| d == "analytics_v2"));

    let analytics = client.with_database("analytics_v2");
    analytics
        .exec("CREATE TABLE items (id UInt64, qty Int64) ORDER BY id")
        .await
        .unwrap();

    // Named row insert + describe + count + truncate
    let mut row1 = BTreeMap::new();
    row1.insert("id".to_string(), Value::Uint(1));
    row1.insert("qty".to_string(), Value::Int(10));
    let mut row2 = BTreeMap::new();
    row2.insert("id".to_string(), Value::Uint(2));
    row2.insert("qty".to_string(), Value::Int(20));
    let ins = analytics.insert("items", vec![row1, row2]).await.unwrap();
    assert_eq!(ins.rows_sent, 2);
    let item_count: u64 = analytics
        .query("SELECT count() FROM items")
        .await
        .unwrap()
        .scalar()
        .await
        .unwrap();
    assert_eq!(item_count, 2);

    let desc = analytics
        .query("DESCRIBE TABLE items")
        .await
        .unwrap()
        .all()
        .await
        .unwrap();
    assert!(desc.len() >= 2);

    analytics.exec("TRUNCATE TABLE items").await.unwrap();
    let item_count_after_trunc: u64 = analytics
        .query("SELECT count() FROM items")
        .await
        .unwrap()
        .scalar()
        .await
        .unwrap();
    assert_eq!(item_count_after_trunc, 0);

    // 2. Scoped client.session(...) with typed use_database / prepare / execute_prepared / deallocate
    let qty_res: i64 = client
        .session(SessionOptions::default(), |sess| async move {
            sess.use_database("analytics_v2").await?;
            let cur_db: String = sess
                .query("SELECT current_database()")
                .await?
                .scalar()
                .await?;
            assert_eq!(cur_db, "analytics_v2");

            sess.insert(
                "items",
                vec![
                    vec![Value::Uint(1), Value::Int(10)],
                    vec![Value::Uint(2), Value::Int(25)],
                    vec![Value::Uint(3), Value::Int(30)],
                ],
            )
            .await?;

            sess.prepare("get_item", "SELECT qty FROM items WHERE id = $1")
                .await?;
            let q: i64 = sess
                .execute_prepared("get_item", &[Value::Uint(2)])
                .await?
                .scalar()
                .await?;
            sess.deallocate("get_item").await?;
            Ok(q)
        })
        .await
        .unwrap();
    assert_eq!(qty_res, 25);

    // 3. Unified Executor trait across Client, Session, and Tx
    async fn total_qty(exec: &dyn Executor) -> coordinatordb::Result<i64> {
        exec.query("SELECT sum(qty) FROM items")
            .await?
            .scalar()
            .await
    }
    assert_eq!(total_qty(&analytics).await.unwrap(), 65);
    let sum_in_sess: i64 = analytics
        .session(SessionOptions::default(), |sess| async move {
            total_qty(&sess).await
        })
        .await
        .unwrap();
    assert_eq!(sum_in_sess, 65);
    let sum_in_tx: i64 = analytics
        .transaction(
            TxOptions::default(),
            |tx| async move { total_qty(&tx).await },
        )
        .await
        .unwrap();
    assert_eq!(sum_in_tx, 65);
    analytics.exec("DROP TABLE IF EXISTS items").await.unwrap();

    // 4. MVCC Tx: read-your-own-writes, external isolation, with_savepoint, and live conflict retry
    client
        .exec("CREATE TABLE accounts (id UInt64, balance Int64) ORDER BY id")
        .await
        .unwrap();
    client
        .insert(
            "accounts",
            vec![
                vec![Value::Uint(1), Value::Int(100)],
                vec![Value::Uint(2), Value::Int(200)],
            ],
        )
        .await
        .unwrap();

    let ext_client = client.clone();
    client
        .transaction(TxOptions::default(), move |tx| {
            let ext_client = ext_client.clone();
            async move {
                assert!(tx.in_transaction());
                tx.exec("INSERT INTO accounts VALUES (3, 300)").await?;
                let inside: u64 = tx
                    .query("SELECT count() FROM accounts")
                    .await?
                    .scalar()
                    .await?;
                assert_eq!(inside, 3);
                let outside: u64 = ext_client
                    .query("SELECT count() FROM accounts")
                    .await?
                    .scalar()
                    .await?;
                assert_eq!(outside, 2);

                let sp_res: coordinatordb::Result<()> = tx
                    .with_savepoint("sp_a", |tx| async move {
                        tx.exec("INSERT INTO accounts VALUES (4, 400)").await?;
                        let with_sp: u64 = tx
                            .query("SELECT count() FROM accounts")
                            .await?
                            .scalar()
                            .await?;
                        assert_eq!(with_sp, 4);
                        Err(Error::Protocol("undo sp_a".to_string()))
                    })
                    .await;
                assert!(sp_res.is_err());

                let after_rb: u64 = tx
                    .query("SELECT count() FROM accounts")
                    .await?
                    .scalar()
                    .await?;
                assert_eq!(after_rb, 3);
                Ok(())
            }
        })
        .await
        .unwrap();

    let acct_count: u64 = client
        .query("SELECT count() FROM accounts")
        .await
        .unwrap()
        .scalar()
        .await
        .unwrap();
    assert_eq!(acct_count, 3);

    // Live TRANSACTION_CONFLICT (1110) with max_retries
    let client_for_writer = client.clone();
    let attempts = Arc::new(AtomicUsize::new(0));
    let attempts_cb = Arc::clone(&attempts);
    client
        .transaction(
            TxOptions {
                max_retries: 3,
                retry_base_delay: Duration::from_millis(10),
                retry_max_delay: Duration::from_millis(50),
                ..TxOptions::default()
            },
            move |tx| {
                let writer = client_for_writer.clone();
                let attempts_cb = Arc::clone(&attempts_cb);
                async move {
                    let n = attempts_cb.fetch_add(1, Ordering::SeqCst);
                    let cur: i64 = tx
                        .query("SELECT balance FROM accounts WHERE id = 1")
                        .await?
                        .scalar()
                        .await?;
                    if n == 0 {
                        writer
                            .exec("UPDATE accounts SET balance = 150 WHERE id = 1")
                            .await?;
                    }
                    tx.exec_with(
                        "UPDATE accounts SET balance = ? WHERE id = 1",
                        RequestOptions::default().with_args([Value::Int(cur + 10)]),
                    )
                    .await?;
                    Ok(())
                }
            },
        )
        .await
        .unwrap();

    let final_bal: i64 = client
        .query("SELECT balance FROM accounts WHERE id = 1")
        .await
        .unwrap()
        .scalar()
        .await
        .unwrap();
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    assert_eq!(final_bal, 160);

    // 5. Session::close() while live cursor is open -> Error::SessionClosed
    client
        .exec("CREATE TABLE live_abort_tbl (id UInt64, pad String) ORDER BY id")
        .await
        .unwrap();
    let mut ab = client
        .batch(
            "live_abort_tbl",
            BatchOptions::default().with_columns(["id", "pad"]),
        )
        .unwrap();
    let pad = "p".repeat(128);
    for i in 1u64..=3_000 {
        ab.append(&[Value::Uint(i), Value::from(pad.as_str())])
            .await
            .unwrap();
    }
    assert_eq!(ab.send().await.unwrap().rows_sent, 3_000);

    let live_sess = client.open_session(SessionOptions::default()).unwrap();
    let mut live_cur = live_sess
        .query("SELECT id, pad FROM live_abort_tbl ORDER BY id")
        .await
        .unwrap();
    let first = live_cur.next_row().await.unwrap().unwrap();
    assert_eq!(first.get::<u64>(0).unwrap(), 1);
    live_sess.close().await.unwrap();
    let mut saw_closed = false;
    loop {
        match live_cur.next_row().await {
            Ok(Some(_)) => continue,
            Ok(None) => break,
            Err(Error::SessionClosed) => {
                saw_closed = true;
                break;
            }
            Err(other) => panic!("expected Error::SessionClosed, got {other:?}"),
        }
    }
    assert!(saw_closed);

    // Verify hooks observed requests and responses, and drop database cleanup works
    assert!(before_count.load(Ordering::SeqCst) > 5);
    assert!(after_count.load(Ordering::SeqCst) > 5);

    client
        .exec("DROP DATABASE IF EXISTS analytics_v2")
        .await
        .unwrap();
    let dbs_after: Vec<String> = client
        .with_read_only(true)
        .query("SHOW DATABASES")
        .await
        .unwrap()
        .column(0)
        .await
        .unwrap();
    assert!(!dbs_after.iter().any(|d| d == "analytics_v2"));

    // Closing scoped clone must not break root client!
    analytics.close().await.unwrap();
    assert!(analytics.is_closed());
    assert!(!root.is_closed());
    assert!(root.ping().await.unwrap().ok);
    root.close().await.unwrap();
    assert!(root.is_closed());
}

#[tokio::test]
async fn live_settings_async_insert_query_id_compression_and_typed_query_as() {
    let Some(srv) = LiveServer::start(None).await else {
        return;
    };

    let observed_qids = Arc::new(std::sync::Mutex::new(Vec::<Option<String>>::new()));
    let observed_hook = Arc::clone(&observed_qids);
    let root = Client::connect(&format!("coordinatordb://{}/default", srv.addr))
        .unwrap()
        .with_hook(Hooks::new().on_after_response(move |ev| {
            observed_hook.lock().unwrap().push(ev.query_id.clone());
        }));

    root.exec(
        "CREATE TABLE live_events (
            id UInt64,
            kind String,
            amount Decimal(12, 2)
        ) ORDER BY (kind, id)",
    )
    .await
    .unwrap();

    // 1. Live `with_setting` + `with_query_id` + `with_compression`
    let scoped = root
        .with_setting("max_workers", 2)
        .with_query_id("live-qid-42")
        .with_compression(true);

    // 2. Live `async_insert=1&wait_for_async_insert=1` via InsertOptions & BatchOptions
    let ins_res = scoped
        .insert_with(
            "live_events",
            vec![
                vec![
                    Value::Uint(1),
                    Value::from("buy"),
                    Value::Decimal(Decimal::parse("10.50").unwrap()),
                ],
                vec![
                    Value::Uint(2),
                    Value::from("buy"),
                    Value::Decimal(Decimal::parse("20.25").unwrap()),
                ],
            ],
            InsertOptions::default()
                .with_columns(["id", "kind", "amount"])
                .with_setting("async_insert", true)
                .with_setting("wait_for_async_insert", true)
                .with_query_id("ins-qid-1"),
        )
        .await
        .unwrap();
    assert_eq!(ins_res.rows_sent, 2);
    assert_eq!(ins_res.meta().query_id.as_deref(), Some("ins-qid-1"));

    let mut batch = scoped
        .batch(
            "live_events",
            BatchOptions::default()
                .with_columns(["id", "kind", "amount"])
                .with_setting("async_insert", true)
                .with_setting("wait_for_async_insert", true),
        )
        .unwrap();
    batch
        .append(&[
            Value::Uint(3),
            Value::from("refund"),
            Value::Decimal(Decimal::parse("5.00").unwrap()),
        ])
        .await
        .unwrap();
    let batch_res = batch.send().await.unwrap();
    assert_eq!(batch_res.rows_sent, 1);
    assert_eq!(batch_res.meta().query_id.as_deref(), Some("live-qid-42"));

    // 3. Query with `with_compression(true)` + `with_query_id` + `with_setting`
    let qr = scoped
        .with_read_only(true)
        .query("SELECT kind, count() AS n, sum(amount) AS total FROM live_events GROUP BY kind ORDER BY kind")
        .await
        .unwrap();
    assert_eq!(qr.meta().query_id.as_deref(), Some("live-qid-42"));

    // Always-available zero-dep FromRow hydration
    #[derive(Debug, PartialEq, Eq)]
    struct ManualStats {
        kind: String,
        n: u64,
        total: Decimal,
    }
    impl FromRow for ManualStats {
        fn from_row(row: &Row) -> coordinatordb::Result<Self> {
            Ok(Self {
                kind: row.get_by_name("kind")?,
                n: row.get_by_name("n")?,
                total: row.get_by_name("total")?,
            })
        }
    }
    let manual = qr.all_from_row::<ManualStats>().await.unwrap();
    assert_eq!(
        manual,
        vec![
            ManualStats {
                kind: "buy".into(),
                n: 2,
                total: Decimal::parse("30.75").unwrap(),
            },
            ManualStats {
                kind: "refund".into(),
                n: 1,
                total: Decimal::parse("5").unwrap(),
            },
        ]
    );

    // Export with compression enabled
    let exported = scoped
        .with_read_only(true)
        .export("SELECT count() AS c FROM live_events", Format::JsonLines)
        .await
        .unwrap();
    assert_eq!(exported.meta().query_id.as_deref(), Some("live-qid-42"));
    let exported_bytes = exported.bytes().await.unwrap();
    assert!(!exported_bytes.is_empty());

    // 4. Live session with scoped settings closes cleanly (session_close=1 MUST NOT emit settings!)
    scoped
        .session(SessionOptions::default(), |sess| async move {
            let cnt: u64 = sess
                .query("SELECT count() FROM live_events")
                .await?
                .scalar()
                .await?;
            assert_eq!(cnt, 3);
            Ok(())
        })
        .await
        .unwrap();

    // 5. Live serde `query_as::<EventStats>` on Client, Session, and Tx
    #[cfg(feature = "serde")]
    {
        #[derive(Debug, PartialEq, Eq, serde::Deserialize)]
        struct EventStats {
            kind: String,
            n: u64,
            total: Decimal,
        }

        let sql = "SELECT kind, count() AS n, sum(amount) AS total FROM live_events GROUP BY kind ORDER BY kind";
        let stats: Vec<EventStats> = scoped.with_read_only(true).query_as(sql).await.unwrap();
        assert_eq!(stats.len(), 2);
        assert_eq!(stats[0].kind, "buy");
        assert_eq!(stats[0].n, 2);
        assert_eq!(stats[0].total, Decimal::parse("30.75").unwrap());
        assert_eq!(stats[1].kind, "refund");
        assert_eq!(stats[1].n, 1);

        let filtered: Vec<EventStats> = scoped
            .with_read_only(true)
            .query_as_with(
                "SELECT kind, count() AS n, sum(amount) AS total FROM live_events WHERE kind = {k:String} GROUP BY kind",
                RequestOptions::default().with_param("k", "buy"),
            )
            .await
            .unwrap();
        assert_eq!(filtered.len(), 1);
        assert_eq!(filtered[0].n, 2);

        let tx_stats: Vec<EventStats> = scoped
            .transaction(TxOptions::default().read_only(true), |tx| async move {
                tx.query_as(sql).await
            })
            .await
            .unwrap();
        assert_eq!(tx_stats, stats);
    }

    assert!(observed_qids
        .lock()
        .unwrap()
        .iter()
        .any(|q| q.as_deref() == Some("live-qid-42")));
    assert!(observed_qids
        .lock()
        .unwrap()
        .iter()
        .any(|q| q.as_deref() == Some("ins-qid-1")));
}

#[tokio::test]
async fn live_sql_builder_and_fragments_roundtrip_and_injection_safety() {
    let Some(srv) = LiveServer::start(None).await else {
        return;
    };

    let client = Client::connect(&format!("coordinatordb://{}/default", srv.addr)).unwrap();

    // Tricky table and column names containing spaces, double-quotes, and backslashes
    let table = r#"weird "tbl" \1"#;
    let col_id = "id";
    let col_tag = r#"tag "name""#;
    let col_note = r#"note\raw"#;

    // 1. Dynamic DDL via SqlBuilder passed directly as `&frag` to `client.exec(&frag)`
    let create_sql = SqlBuilder::new()
        .push("CREATE TABLE ")
        .push_qualified_ident(["default", table])
        .push(" (")
        .push_ident(col_id)
        .push(" UInt64, ")
        .push_ident(col_tag)
        .push(" String, ")
        .push_ident(col_note)
        .push(" String) ORDER BY ")
        .push_ident(col_id)
        .build()
        .unwrap();
    client.exec(&create_sql).await.unwrap();

    // 2. Insert rows including classic SQL injection payloads via SqlBuilder + client.exec(&frag)
    let payload_1 = "admin' OR '1'='1'; DROP TABLE users; --";
    let payload_2 = r"val\' ; SELECT 1 -- \n";

    let insert_sql = SqlBuilder::new()
        .push("INSERT INTO ")
        .push_ident(table)
        .push(" (")
        .push_fragment(SqlFragment::join(
            [
                SqlFragment::ident(col_id).unwrap(),
                SqlFragment::ident(col_tag).unwrap(),
                SqlFragment::ident(col_note).unwrap(),
            ],
            ", ",
        ))
        .push(") VALUES (")
        .push_list([Value::Uint(1), Value::from("alpha"), Value::from(payload_1)])
        .push("), (")
        .push_list([Value::Uint(2), Value::from("beta"), Value::from(payload_2)])
        .push("), (")
        .push_list([Value::Uint(3), Value::from("gamma"), Value::from("plain")])
        .push(")")
        .build()
        .unwrap();
    client.exec(&insert_sql).await.unwrap();

    // 3. Populated WHERE clause with AND / OR precedence + IN list via `&frag` on `client.query(&frag)`
    let tag_in = SqlBuilder::new()
        .push_ident(col_tag)
        .push(" IN (")
        .push_list(["alpha", "beta"])
        .push(")")
        .build()
        .unwrap();
    let or_group = SqlFragment::or([
        SqlBuilder::new()
            .push_ident(col_id)
            .push(" = ")
            .push_value(1u64)
            .build()
            .unwrap(),
        SqlBuilder::new()
            .push_ident(col_note)
            .push(" = ")
            .push_value(payload_2)
            .build()
            .unwrap(),
    ]);
    let filtered_sql = SqlBuilder::new()
        .push("SELECT ")
        .push_ident(col_id)
        .push(", ")
        .push_ident(col_tag)
        .push(", ")
        .push_ident(col_note)
        .push(" FROM ")
        .push_qualified_ident(["default", table])
        .push_where([tag_in, SqlFragment::empty(), or_group])
        .push(" ORDER BY ")
        .push_ident(col_id)
        .build()
        .unwrap();

    let rows = client
        .query(&filtered_sql)
        .await
        .unwrap()
        .all()
        .await
        .unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].get::<u64>(0).unwrap(), 1);
    assert_eq!(rows[0].get::<String>(1).unwrap(), "alpha");
    assert_eq!(rows[0].get::<String>(2).unwrap(), payload_1);
    assert_eq!(rows[1].get::<u64>(0).unwrap(), 2);
    assert_eq!(rows[1].get::<String>(1).unwrap(), "beta");
    assert_eq!(rows[1].get::<String>(2).unwrap(), payload_2);

    // 4. Empty WHERE clause returns all 3 rows without emitting a dangling `WHERE`
    let unfiltered_sql = SqlBuilder::new()
        .push("SELECT ")
        .push_ident(col_id)
        .push(" AS id, ")
        .push_ident(col_tag)
        .push(" AS tag FROM ")
        .push_ident(table)
        .push_where([SqlFragment::empty()])
        .push(" ORDER BY ")
        .push_ident(col_id)
        .build()
        .unwrap();
    let all_ids: Vec<u64> = client
        .query(&unfiltered_sql)
        .await
        .unwrap()
        .column("id")
        .await
        .unwrap();
    assert_eq!(all_ids, vec![1, 2, 3]);

    // 5. Direct `&frag` with `client.export(&frag, ...)` and `client.query_as::<T>(&frag)`
    let exported = client
        .with_read_only(true)
        .export(&unfiltered_sql, Format::JsonLines)
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert!(!exported.is_empty());

    #[cfg(feature = "serde")]
    {
        #[derive(Debug, PartialEq, Eq, serde::Deserialize)]
        struct ItemRow {
            id: u64,
            tag: String,
        }
        let typed: Vec<ItemRow> = client
            .with_read_only(true)
            .query_as(&unfiltered_sql)
            .await
            .unwrap();
        assert_eq!(
            typed,
            vec![
                ItemRow {
                    id: 1,
                    tag: "alpha".into(),
                },
                ItemRow {
                    id: 2,
                    tag: "beta".into(),
                },
                ItemRow {
                    id: 3,
                    tag: "gamma".into(),
                },
            ]
        );
    }

    // 6. Direct `&frag` on Session and Tx (including exact round-trip of injection payload lookup)
    let lookup_injection = SqlBuilder::new()
        .push("SELECT ")
        .push_ident(col_id)
        .push(" FROM ")
        .push_ident(table)
        .push(" WHERE ")
        .push_ident(col_note)
        .push(" = ")
        .push_value(payload_1)
        .build()
        .unwrap();

    let sess_id: u64 = client
        .session(SessionOptions::default(), |sess| {
            let q = lookup_injection.clone();
            async move { sess.query(&q).await?.scalar().await }
        })
        .await
        .unwrap();
    assert_eq!(sess_id, 1);

    let tx_count: u64 = client
        .transaction(TxOptions::default(), |tx| {
            let q = filtered_sql.clone();
            let tbl = table.to_string();
            let cid = col_id.to_string();
            let ctag = col_tag.to_string();
            let cnote = col_note.to_string();
            async move {
                let ins = SqlBuilder::new()
                    .push("INSERT INTO ")
                    .push_ident(&tbl)
                    .push(" (")
                    .push_ident(&cid)
                    .push(", ")
                    .push_ident(&ctag)
                    .push(", ")
                    .push_ident(&cnote)
                    .push(") VALUES (")
                    .push_list([Value::Uint(4), Value::from("alpha"), Value::from(payload_2)])
                    .push(")")
                    .build()?;
                tx.exec(&ins).await?;
                let matched = tx.query(&q).await?.all().await?;
                Ok(matched.len() as u64)
            }
        })
        .await
        .unwrap();
    assert_eq!(tx_count, 3);

    // Cleanup via dynamic DROP TABLE
    let drop_sql = SqlBuilder::new()
        .push("DROP TABLE IF EXISTS ")
        .push_ident(table)
        .build()
        .unwrap();
    client.exec(&drop_sql).await.unwrap();
    client.close().await.unwrap();
}
