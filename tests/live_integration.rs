//! Live integration tests against a real `coordinator-db` server binary.
//!
//! Locates the server via `COORDINATORDB_BINARY` (falling back to
//! `../database/target/release/coordinator-db`). Skips gracefully if no binary is present.

use std::fs;
use std::net::TcpListener;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use bytes::Bytes;
use coordinatordb::tsv::ByteStream;
use coordinatordb::{
    Auth, BatchOptions, Client, CoordinatorDate, CoordinatorDateTime, CoordinatorTime, Decimal,
    Error, ErrorCode, Format, Options, QueryOptions, SessionOptions, TxOptions, Uuid, Value,
};
use futures_core::Stream;
use std::pin::Pin;
use std::task::{Context, Poll};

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

        // Wait until /ping responds 200 OK.
        let probe = Client::open(Options::new(&srv.addr)).unwrap();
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

    let client = Client::open_dsn(&format!("coordinatordb://{}/default", srv.addr)).unwrap();
    let ping = client.ping().await.unwrap();
    assert!(ping.ok);
    assert_eq!(ping.message, "Ok.");
    assert!(ping.endpoint.contains(&srv.addr));
    let ver = client.server_version().await.unwrap();
    assert!(!ver.is_empty(), "version should be non-empty");

    // 1. Round-trip rich types + special floats + high-precision Decimal + Int128/UInt128 + composites
    client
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

    let sample_uuid = Uuid::parse("550e8400-e29b-41d4-a716-446655440000").unwrap();
    let big_dec = Decimal::parse("12345678901234567890123456.1234567891").unwrap();
    client
        .exec_with(
            "INSERT INTO all_types VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            QueryOptions::default().with_args([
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

    let rows = client
        .query_all_with(
            "SELECT * FROM all_types WHERE id = {id:UInt64}",
            QueryOptions::default()
                .with_param("id", 1u64)
                .read_only(true),
        )
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    let r = &rows[0];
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

    // 2. Lossless arbitrary binary bytes (0x00, 0xFF, 0xFE, \r, \n) via raw_strings: true
    client
        .exec("CREATE TABLE bin_tbl (id UInt64, data String) ORDER BY id")
        .await
        .unwrap();
    let raw_bin = vec![0x00, 0xff, 0xfe, b'\r', b'\n', b'\t', b'\\', 0x01];
    client
        .exec_with(
            "INSERT INTO bin_tbl VALUES (?, ?)",
            QueryOptions::default().with_args([Value::Uint(1), Value::Bytes(raw_bin.clone())]),
        )
        .await
        .unwrap();
    let bin_rows = client
        .query_all_with(
            "SELECT data FROM bin_tbl WHERE id = 1",
            QueryOptions::default().raw_strings(true).read_only(true),
        )
        .await
        .unwrap();
    assert_eq!(
        bin_rows[0].get_raw_bytes(0).unwrap(),
        Some(raw_bin.as_slice())
    );
    assert_eq!(bin_rows[0].get::<Vec<u8>>(0).unwrap(), raw_bin);

    // 3. Streaming 10,000-row Batch (SQLValues) + Parquet export & re-import via insert_stream
    client
        .exec("CREATE TABLE batch_tbl (id UInt64, label String) ORDER BY id")
        .await
        .unwrap();
    let mut batch = client
        .prepare_batch("INSERT INTO batch_tbl (id, label)", BatchOptions::default())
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
    assert_eq!(batch.send().await.unwrap(), 10_000);
    let cnt: u64 = client
        .query_scalar("SELECT count() FROM batch_tbl")
        .await
        .unwrap();
    assert_eq!(cnt, 10_000);

    // Verify empty string, "NULL", and "\N" stayed literal strings (not NULL)
    let edge_rows = client
        .query_all("SELECT id, label FROM batch_tbl WHERE id <= 3 ORDER BY id")
        .await
        .unwrap();
    assert_eq!(edge_rows[0].get_by_name::<String>("label").unwrap(), "");
    assert_eq!(edge_rows[1].get_by_name::<String>("label").unwrap(), "NULL");
    assert_eq!(edge_rows[2].get_by_name::<String>("label").unwrap(), "\\N");

    // Export Parquet and re-import into a fresh table via insert_stream
    let parquet_bytes = client
        .export_bytes(
            "SELECT id, label FROM batch_tbl WHERE id <= 50 ORDER BY id",
            Format::Parquet,
            QueryOptions::default().read_only(true),
        )
        .await
        .unwrap();
    assert!(parquet_bytes.starts_with(b"PAR1"), "valid Parquet magic");

    client
        .exec("CREATE TABLE batch_tbl_copy (id UInt64, label String) ORDER BY id")
        .await
        .unwrap();
    let body: ByteStream = Box::pin(VecByteStream(Some(Bytes::from(parquet_bytes))));
    client
        .insert_stream(
            "INSERT INTO batch_tbl_copy (id, label)",
            Format::Parquet,
            body,
            QueryOptions::default(),
        )
        .await
        .unwrap();
    let copy_cnt: u64 = client
        .query_scalar("SELECT count() FROM batch_tbl_copy")
        .await
        .unwrap();
    assert_eq!(copy_cnt, 50);

    // 4. Stateful Session (TEMP TABLE + early cursor close before session.close())
    let sess = client.new_session(SessionOptions::default()).unwrap();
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
        .query_scalar("SELECT sum(k) FROM scratch")
        .await
        .unwrap();
    assert_eq!(sum, 60);
    sess.close().await.unwrap();

    // 5. Interactive MVCC Transaction with savepoint, read-your-own-writes, and rollback
    client
        .exec("CREATE TABLE tx_tbl (id UInt64, v String) ORDER BY id")
        .await
        .unwrap();
    client
        .tx(TxOptions::default(), |tx| async move {
            tx.exec("INSERT INTO tx_tbl VALUES (1, 'committed')")
                .await?;
            tx.savepoint("sp1").await?;
            tx.exec("INSERT INTO tx_tbl VALUES (2, 'rolled_back')")
                .await?;
            let mid: u64 = tx.query_scalar("SELECT count() FROM tx_tbl").await?;
            assert_eq!(mid, 2);
            tx.rollback_to("sp1").await?;
            tx.release_savepoint("sp1").await?;
            let after: u64 = tx.query_scalar("SELECT count() FROM tx_tbl").await?;
            assert_eq!(after, 1);
            Ok(())
        })
        .await
        .unwrap();

    let committed_cnt: u64 = client
        .query_scalar("SELECT count() FROM tx_tbl")
        .await
        .unwrap();
    assert_eq!(committed_cnt, 1);

    // 6. Multi-endpoint failover (unreachable node1 -> live node2)
    let failover_dsn = format!("coordinatordb://127.0.0.1:1,{}/default", srv.addr);
    let fo_client = Client::open_dsn(&failover_dsn).unwrap();
    let fo_ping = fo_client.ping().await.unwrap();
    assert!(fo_ping.ok);
    assert_eq!(fo_ping.message, "Ok.");
    assert!(fo_ping.endpoint.contains(&srv.addr));
    let one: u64 = fo_client.query_scalar("SELECT 1").await.unwrap();
    assert_eq!(one, 1);

    // 7. Structured engine error code matching
    let err = client
        .exec("SELECT * FROM definitely_missing_table_xyz")
        .await
        .unwrap_err();
    assert!(err.is_code(ErrorCode::UNKNOWN_TABLE));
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

    // Wrong credentials -> 401 AUTHENTICATION_FAILED (5008)
    let mut bad_opts = Options::new(&srv.addr);
    bad_opts.auth = Auth::new("analyst", "wrong");
    let bad_client = Client::open(bad_opts).unwrap();
    let err = bad_client.ping().await.unwrap_err();
    assert!(
        err.is_code(ErrorCode::AUTHENTICATION_FAILED),
        "expected AUTHENTICATION_FAILED (5008), got {err:?}"
    );
    assert_eq!(err.as_server().unwrap().code.code(), 5008);
    assert_eq!(err.as_server().unwrap().http_status, 401);

    // Anonymous query -> 401 AUTHENTICATION_REQUIRED (5007)
    let anon_client = Client::open(Options::new(&srv.addr)).unwrap();
    let anon_err = anon_client
        .query_scalar::<u64>("SELECT 1")
        .await
        .unwrap_err();
    assert!(
        anon_err.is_code(ErrorCode::AUTHENTICATION_REQUIRED),
        "expected AUTHENTICATION_REQUIRED (5007), got {anon_err:?}"
    );
    assert_eq!(anon_err.as_server().unwrap().code.code(), 5007);
    assert_eq!(anon_err.as_server().unwrap().http_status, 401);

    // Valid credentials -> ping & query succeed
    let mut good_opts = Options::new(&srv.addr);
    good_opts.auth = Auth::new("analyst", "s3cr3t-rs-pass!");
    let good_client = Client::open(good_opts).unwrap();
    let good_ping = good_client.ping().await.unwrap();
    assert!(good_ping.ok);
    assert_eq!(good_ping.message, "Ok.");
    assert!(good_ping.endpoint.contains(&srv.addr));
    let user: String = good_client
        .query_scalar_with(
            "SELECT current_user()",
            QueryOptions::default().read_only(true),
        )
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

    // Direct ping & ping_with_timeout
    let direct = Client::open(Options::new(&srv.addr)).unwrap();
    let p1 = direct.ping().await.unwrap();
    assert!(p1.ok);
    assert_eq!(p1.message, "Ok.");
    assert_eq!(p1.endpoint, format!("http://{}", srv.addr));
    assert!(p1.latency < Duration::from_secs(5));

    let p2 = direct
        .ping_with_timeout(Some(Duration::from_secs(5)))
        .await
        .unwrap();
    assert!(p2.ok);
    assert_eq!(p2.message, "Ok.");
    assert_eq!(p2.endpoint, format!("http://{}", srv.addr));

    direct
        .exec("CREATE TABLE fo_tbl (id UInt64, src String) ORDER BY id")
        .await
        .unwrap();

    let dsn = format!("coordinatordb://{dead},{}/default", srv.addr);

    // 1. Fresh client -> ping() failover
    let c_ping = Client::open_dsn(&dsn).unwrap();
    let fp = c_ping.ping().await.unwrap();
    assert!(fp.ok);
    assert_eq!(fp.message, "Ok.");
    assert_eq!(fp.endpoint, format!("http://{}", srv.addr));

    // 2. Fresh client (without prior ping!) -> query() failover
    let c_query = Client::open_dsn(&dsn).unwrap();
    let one: u64 = c_query.query_scalar("SELECT 1").await.unwrap();
    assert_eq!(one, 1);

    // 3. Fresh client (without prior ping!) -> exec() pre-connect failover
    let c_exec = Client::open_dsn(&dsn).unwrap();
    c_exec
        .exec("INSERT INTO fo_tbl VALUES (1, 'exec')")
        .await
        .unwrap();

    // 4. Fresh client (without prior ping!) -> insert_stream() pre-connect failover
    let c_stream = Client::open_dsn(&dsn).unwrap();
    let tsv_payload = Bytes::from_static(b"2\tinsert_stream\n3\tinsert_stream2\n");
    let body: ByteStream = Box::pin(VecByteStream(Some(tsv_payload)));
    c_stream
        .insert_stream(
            "INSERT INTO fo_tbl (id, src)",
            Format::Tsv,
            body,
            QueryOptions::default(),
        )
        .await
        .unwrap();

    // 5. Fresh client (without prior ping!) -> prepare_batch() pre-connect failover
    let c_batch = Client::open_dsn(&dsn).unwrap();
    let mut batch = c_batch
        .prepare_batch("INSERT INTO fo_tbl (id, src)", BatchOptions::default())
        .unwrap();
    batch
        .append(&[Value::Uint(4), Value::from("batch")])
        .await
        .unwrap();
    batch
        .append(&[Value::Uint(5), Value::from("batch2")])
        .await
        .unwrap();
    assert_eq!(batch.send().await.unwrap(), 2);

    let count: u64 = direct
        .query_scalar("SELECT count() FROM fo_tbl")
        .await
        .unwrap();
    assert_eq!(count, 5);
}

#[tokio::test]
async fn live_scenario2_read_only_enforcement_across_options_query_session_and_tx() {
    let Some(srv) = LiveServer::start(None).await else {
        return;
    };
    let rw = Client::open_dsn(&format!("coordinatordb://{}/default", srv.addr)).unwrap();
    rw.exec("CREATE TABLE ro_guard (id UInt64, v String) ORDER BY id")
        .await
        .unwrap();
    rw.exec("INSERT INTO ro_guard VALUES (1, 'seed')")
        .await
        .unwrap();

    // A. Client with Options.read_only = true (via DSN ?read_only=true)
    let ro = Client::open_dsn(&format!(
        "coordinatordb://{}/default?read_only=true",
        srv.addr
    ))
    .unwrap();
    let cnt: u64 = ro
        .query_scalar("SELECT count() FROM ro_guard")
        .await
        .unwrap();
    assert_eq!(cnt, 1);

    assert_read_only_server_err(
        ro.exec("CREATE TABLE ro_blocked1 (id UInt64) ORDER BY id")
            .await
            .unwrap_err(),
        "Options.read_only CREATE TABLE",
    );
    assert_read_only_server_err(
        ro.exec("INSERT INTO ro_guard VALUES (2, 'bad')")
            .await
            .unwrap_err(),
        "Options.read_only INSERT",
    );
    assert_read_only_server_err(
        ro.exec("DROP TABLE ro_guard").await.unwrap_err(),
        "Options.read_only DROP TABLE",
    );
    assert_read_only_server_err(
        ro.query("INSERT INTO ro_guard VALUES (2, 'ret') RETURNING id")
            .await
            .unwrap_err(),
        "Options.read_only INSERT RETURNING",
    );
    assert!(
        ro.prepare_batch("INSERT INTO ro_guard (id, v)", BatchOptions::default())
            .is_err(),
        "Options.read_only prepare_batch must fail explicitly"
    );
    let body: ByteStream = Box::pin(VecByteStream(Some(Bytes::from_static(b"2\tbad\n"))));
    assert!(
        ro.insert_stream(
            "INSERT INTO ro_guard (id, v)",
            Format::Tsv,
            body,
            QueryOptions::default()
        )
        .await
        .is_err(),
        "Options.read_only insert_stream must fail explicitly"
    );

    // B. Per-query QueryOptions::read_only(true) on a read-write client
    let cnt2: u64 = rw
        .query_scalar_with(
            "SELECT count() FROM ro_guard",
            QueryOptions::default().read_only(true),
        )
        .await
        .unwrap();
    assert_eq!(cnt2, 1);
    assert_read_only_server_err(
        rw.exec_with(
            "CREATE TABLE ro_blocked2 (id UInt64) ORDER BY id",
            QueryOptions::default().read_only(true),
        )
        .await
        .unwrap_err(),
        "QueryOptions.read_only CREATE TABLE",
    );
    assert_read_only_server_err(
        rw.exec_with(
            "INSERT INTO ro_guard VALUES (3, 'bad')",
            QueryOptions::default().read_only(true),
        )
        .await
        .unwrap_err(),
        "QueryOptions.read_only INSERT",
    );
    assert_read_only_server_err(
        rw.exec_with(
            "DROP TABLE ro_guard",
            QueryOptions::default().read_only(true),
        )
        .await
        .unwrap_err(),
        "QueryOptions.read_only DROP TABLE",
    );
    assert_read_only_server_err(
        rw.query_with(
            "INSERT INTO ro_guard VALUES (3, 'ret') RETURNING id",
            QueryOptions::default().read_only(true),
        )
        .await
        .unwrap_err(),
        "QueryOptions.read_only INSERT RETURNING",
    );
    let body2: ByteStream = Box::pin(VecByteStream(Some(Bytes::from_static(b"3\tbad\n"))));
    assert!(
        rw.insert_stream(
            "INSERT INTO ro_guard (id, v)",
            Format::Tsv,
            body2,
            QueryOptions::default().read_only(true),
        )
        .await
        .is_err(),
        "QueryOptions.read_only insert_stream must fail explicitly"
    );

    // C. Read-only Session (created from read-only client)
    let ro_sess = ro.new_session(SessionOptions::default()).unwrap();
    let scnt: u64 = ro_sess
        .query_scalar("SELECT count() FROM ro_guard")
        .await
        .unwrap();
    assert_eq!(scnt, 1);
    assert_read_only_server_err(
        ro_sess
            .exec("CREATE TABLE ro_blocked3 (id UInt64) ORDER BY id")
            .await
            .unwrap_err(),
        "Session read_only CREATE TABLE",
    );
    assert_read_only_server_err(
        ro_sess
            .exec("INSERT INTO ro_guard VALUES (4, 'bad')")
            .await
            .unwrap_err(),
        "Session read_only INSERT",
    );
    assert_read_only_server_err(
        ro_sess.exec("DROP TABLE ro_guard").await.unwrap_err(),
        "Session read_only DROP TABLE",
    );
    assert_read_only_server_err(
        ro_sess
            .query("INSERT INTO ro_guard VALUES (4, 'ret') RETURNING id")
            .await
            .unwrap_err(),
        "Session read_only INSERT RETURNING",
    );
    assert!(ro_sess
        .prepare_batch("INSERT INTO ro_guard (id, v)", BatchOptions::default())
        .is_err());
    let body3: ByteStream = Box::pin(VecByteStream(Some(Bytes::from_static(b"4\tbad\n"))));
    assert!(ro_sess
        .insert_stream(
            "INSERT INTO ro_guard (id, v)",
            Format::Tsv,
            body3,
            QueryOptions::default(),
        )
        .await
        .is_err());
    ro_sess.close().await.unwrap();

    // D. Read-only Tx (via TxOptions { read_only: true } on rw client AND default TxOptions on ro client)
    rw.tx(
        TxOptions {
            read_only: true,
            ..TxOptions::default()
        },
        |tx| async move {
            let tcnt: u64 = tx.query_scalar("SELECT count() FROM ro_guard").await?;
            assert_eq!(tcnt, 1);
            assert_read_only_server_err(
                tx.exec("INSERT INTO ro_guard VALUES (5, 'bad')")
                    .await
                    .unwrap_err(),
                "TxOptions.read_only INSERT",
            );
            assert_read_only_server_err(
                tx.exec("CREATE TABLE ro_blocked4 (id UInt64) ORDER BY id")
                    .await
                    .unwrap_err(),
                "TxOptions.read_only CREATE TABLE",
            );
            assert_read_only_server_err(
                tx.exec("DROP TABLE ro_guard").await.unwrap_err(),
                "TxOptions.read_only DROP TABLE",
            );
            assert_read_only_server_err(
                tx.query("INSERT INTO ro_guard VALUES (5, 'ret') RETURNING id")
                    .await
                    .unwrap_err(),
                "TxOptions.read_only INSERT RETURNING",
            );
            assert!(tx
                .prepare_batch("INSERT INTO ro_guard (id, v)", BatchOptions::default())
                .is_err());
            let body4: ByteStream = Box::pin(VecByteStream(Some(Bytes::from_static(b"5\tbad\n"))));
            assert!(tx
                .insert_stream(
                    "INSERT INTO ro_guard (id, v)",
                    Format::Tsv,
                    body4,
                    QueryOptions::default(),
                )
                .await
                .is_err());
            Ok(())
        },
    )
    .await
    .unwrap();

    // Also verify ro.tx(...) inherits read_only=true cleanly (BEGIN READ ONLY + SELECT + COMMIT)
    let ro_tx_cnt: u64 = ro
        .tx(TxOptions::default(), |tx| async move {
            let c: u64 = tx.query_scalar("SELECT count() FROM ro_guard").await?;
            assert_read_only_server_err(
                tx.exec("INSERT INTO ro_guard VALUES (6, 'bad')")
                    .await
                    .unwrap_err(),
                "ro_client.tx INSERT",
            );
            Ok(c)
        })
        .await
        .unwrap();
    assert_eq!(ro_tx_cnt, 1);

    // Final invariant: ro_guard still intact with exactly 1 seed row!
    let final_cnt: u64 = rw
        .query_scalar("SELECT count() FROM ro_guard")
        .await
        .unwrap();
    assert_eq!(final_cnt, 1);
}

#[tokio::test]
async fn live_scenario3_full_data_types_roundtrip_and_from_value_ergonomics() {
    let Some(srv) = LiveServer::start(None).await else {
        return;
    };
    let client = Client::open_dsn(&format!("coordinatordb://{}/default", srv.addr)).unwrap();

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
            QueryOptions::default().with_args([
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

    // Also test Nullable(String) with "" vs literal "\N"
    client
        .exec("CREATE TABLE opt_str_tbl (id UInt64, s Nullable(String)) ORDER BY id")
        .await
        .unwrap();
    client
        .exec_with(
            "INSERT INTO opt_str_tbl VALUES (?, ?), (?, ?), (?, ?)",
            QueryOptions::default().with_args([
                Value::Uint(1),
                Value::Null,
                Value::Uint(2),
                Value::from(""),
                Value::Uint(3),
                Value::from("\\N"),
            ]),
        )
        .await
        .unwrap();
    let opt_rows = client
        .query_all("SELECT id, s FROM opt_str_tbl ORDER BY id")
        .await
        .unwrap();
    assert_eq!(
        opt_rows[0].get_by_name::<Option<String>>("s").unwrap(),
        None
    );
    assert_eq!(
        opt_rows[1]
            .get_by_name::<Option<String>>("s")
            .unwrap()
            .as_deref(),
        Some("")
    );
    assert_eq!(
        opt_rows[2]
            .get_by_name::<Option<String>>("s")
            .unwrap()
            .as_deref(),
        Some("\\N")
    );

    // Read full_types back with raw_strings=false and verify every column + FromValue ergonomics
    let rows = client
        .query_all_with(
            "SELECT * FROM full_types WHERE id = 1",
            QueryOptions::default().read_only(true),
        )
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    let r = &rows[0];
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
    assert_eq!(
        r.get_value_by_name("c_arr").unwrap(),
        &Value::Array(vec![
            Value::from(""),
            Value::from("it's"),
            Value::from("\\N")
        ])
    );
    assert_eq!(
        r.get_value_by_name("c_map").unwrap(),
        &Value::Map(vec![
            (Value::from("a'b"), Value::Int(-7)),
            (Value::from("k2"), Value::Int(99)),
        ])
    );
    let json_val = r.get_by_name::<String>("c_json").unwrap();
    let parsed_json: serde_json::Value = serde_json::from_str(&json_val).unwrap();
    assert_eq!(parsed_json["active"], serde_json::Value::Bool(true));
    assert_eq!(parsed_json["n"], serde_json::json!(42));

    // Read Array(Bytes) with raw_strings=true
    let raw_rows = client
        .query_all_with(
            "SELECT c_arr_bytes FROM full_types WHERE id = 1",
            QueryOptions::default().raw_strings(true).read_only(true),
        )
        .await
        .unwrap();
    assert_eq!(
        raw_rows[0].get_value(0).unwrap(),
        &Value::Array(vec![
            Value::Bytes(b"hello".to_vec()),
            Value::Bytes(vec![0x00, 0xff, 0xfe]),
        ])
    );

    // 0-element, 1-element (unsigned + signed), and 2-element Value::Tuple round-trip on live DB
    let tup_rows = client
        .query_all_with(
            "SELECT ? AS t0, ? AS t1u, ? AS t1i, ? AS t2",
            QueryOptions::default()
                .with_args([
                    Value::Tuple(vec![]),
                    Value::Tuple(vec![Value::Uint(42)]),
                    Value::Tuple(vec![Value::Int(-42)]),
                    Value::Tuple(vec![Value::Int(-1), Value::from("hi")]),
                ])
                .read_only(true),
        )
        .await
        .unwrap();
    assert_eq!(tup_rows[0].get_value(0).unwrap(), &Value::Tuple(vec![]));
    assert_eq!(
        tup_rows[0].get_value(1).unwrap(),
        &Value::Tuple(vec![Value::Uint(42)])
    );
    assert_eq!(
        tup_rows[0].get_value(2).unwrap(),
        &Value::Tuple(vec![Value::Int(-42)])
    );
    assert_eq!(
        tup_rows[0].get_value(3).unwrap(),
        &Value::Tuple(vec![Value::Int(-1), Value::from("hi")])
    );

    // Positive BigInt inserted into Int256 column
    client
        .exec("CREATE TABLE bigint_pos (id UInt64, v Int256) ORDER BY id")
        .await
        .unwrap();
    let pos_i256 = "57896044618658097711785492504343953926634992332820282019728792003956564819967";
    client
        .exec_with(
            "INSERT INTO bigint_pos VALUES (?, ?)",
            QueryOptions::default()
                .with_args([Value::Uint(1), Value::BigInt(pos_i256.to_string())]),
        )
        .await
        .unwrap();
    let got_pos_i256: String = client
        .query_scalar("SELECT v FROM bigint_pos WHERE id = 1")
        .await
        .unwrap();
    assert_eq!(got_pos_i256, pos_i256);

    // FORMAT tsv batch with non-UTF-8 Value::Bytes inside Array(String) & quoted Bytes inside Map/Tuple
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
        .prepare_batch(
            "INSERT INTO tsv_comp_bytes (id, arr, mp, tup)",
            BatchOptions {
                format: Format::Tsv,
                ..BatchOptions::default()
            },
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
    assert_eq!(tb.send().await.unwrap(), 1);
    let tb_rows = client
        .query_all_with(
            "SELECT arr, mp, tup FROM tsv_comp_bytes WHERE id = 1",
            QueryOptions::default().raw_strings(true).read_only(true),
        )
        .await
        .unwrap();
    assert_eq!(
        tb_rows[0].get_value(0).unwrap(),
        &Value::Array(vec![
            Value::Bytes(non_utf8_elem),
            Value::Bytes(b"abc".to_vec()),
        ])
    );
    assert_eq!(
        tb_rows[0].get_value(1).unwrap(),
        &Value::Map(vec![(Value::Bytes(b"k'1".to_vec()), Value::Int(7))])
    );
    assert_eq!(
        tb_rows[0].get_value(2).unwrap(),
        &Value::Tuple(vec![Value::Bytes(b"t'1".to_vec()), Value::Int(-9)])
    );
}

#[tokio::test]
async fn live_scenario4_params_batches_formats_rejection_and_large_stream_early_drop() {
    let Some(srv) = LiveServer::start(None).await else {
        return;
    };
    let client = Client::open_dsn(&format!("coordinatordb://{}/default", srv.addr)).unwrap();

    // 1. Typed named params {name:Type}, untyped :name (\N stays literal "\N"), and positional ?
    let param_rows = client
        .query_all_with(
            "SELECT {n:Int64} AS n, {opt:Nullable(String)} AS opt, {arr:Array(String)} AS arr, {f:Float32} AS f, :raw_lit AS raw_lit",
            QueryOptions::default()
                .with_param("n", -123i64)
                .with_param("opt", Value::Null)
                .with_param(
                    "arr",
                    Value::Array(vec![Value::Bytes(b"hello".to_vec()), Value::from("it's")]),
                )
                .with_param("f", Value::Float32(0.1f32))
                .with_param("raw_lit", "\\N")
                .read_only(true),
        )
        .await
        .unwrap();
    assert_eq!(param_rows[0].get_by_name::<i64>("n").unwrap(), -123);
    assert_eq!(
        param_rows[0].get_by_name::<Option<String>>("opt").unwrap(),
        None
    );
    assert_eq!(
        param_rows[0].get_value_by_name("arr").unwrap(),
        &Value::Array(vec![Value::from("hello"), Value::from("it's")])
    );
    assert_eq!(param_rows[0].get_by_name::<f32>("f").unwrap(), 0.1f32);
    assert_eq!(
        param_rows[0].get_by_name::<String>("raw_lit").unwrap(),
        "\\N"
    );

    // Positional ? ignoring quotes, comments, nested block comments, and dollar-quotes
    let pos_rows = client
        .query_all_with(
            "SELECT '?' AS q1, $$?$$ AS q2, $tag$?$tag$ AS q3, ? AS a /* ? /* ? */ */, ? AS b -- ?\n",
            QueryOptions::default()
                .with_args([Value::Int(10), Value::from("bound")])
                .read_only(true),
        )
        .await
        .unwrap();
    assert_eq!(pos_rows[0].get_by_name::<String>("q1").unwrap(), "?");
    assert_eq!(pos_rows[0].get_by_name::<String>("q2").unwrap(), "?");
    assert_eq!(pos_rows[0].get_by_name::<String>("q3").unwrap(), "?");
    assert_eq!(pos_rows[0].get_by_name::<i64>("a").unwrap(), 10);
    assert_eq!(pos_rows[0].get_by_name::<String>("b").unwrap(), "bound");

    // 2. prepare_batch with >= 5,000 rows: Format::SqlValues AND Format::Tsv (with Array/Map/special chars/Null/Bytes)
    client
        .exec(
            "CREATE TABLE batch_rich (
                id UInt64,
                txt Nullable(String),
                arr Array(String),
                mp Map(String, Int64)
            ) ORDER BY id",
        )
        .await
        .unwrap();

    // 5,000 rows via Format::SqlValues
    let mut b_sql = client
        .prepare_batch(
            "INSERT INTO batch_rich (id, txt, arr, mp)",
            BatchOptions {
                format: Format::SqlValues,
                batch_size: 1000,
                ..BatchOptions::default()
            },
        )
        .unwrap();
    for i in 1u64..=5_000 {
        let txt = if i % 100 == 0 {
            Value::Null
        } else if i == 1 {
            Value::from("a\tb\nc\rd\\e'f\\N")
        } else {
            Value::from(format!("sql_{i}"))
        };
        b_sql
            .append(&[
                Value::Uint(i),
                txt,
                Value::Array(vec![Value::from("it's"), Value::Bytes(b"ok".to_vec())]),
                Value::Map(vec![(Value::from("k"), Value::Int(i as i64))]),
            ])
            .await
            .unwrap();
    }
    assert_eq!(b_sql.send().await.unwrap(), 5_000);

    // 5,000 rows via Format::Tsv
    let mut b_tsv = client
        .prepare_batch(
            "INSERT INTO batch_rich (id, txt, arr, mp)",
            BatchOptions {
                format: Format::Tsv,
                batch_size: 1000,
                ..BatchOptions::default()
            },
        )
        .unwrap();
    for i in 5_001u64..=10_000 {
        let txt = if i % 100 == 0 {
            Value::Null
        } else if i == 5_001 {
            Value::from("tsv\tline\nret\rbs\\sq'")
        } else {
            Value::from(format!("tsv_{i}"))
        };
        b_tsv
            .append(&[
                Value::Uint(i),
                txt,
                Value::Array(vec![Value::from("it's"), Value::Bytes(b"bin_ok".to_vec())]),
                Value::Map(vec![(Value::from("m"), Value::Int(i as i64))]),
            ])
            .await
            .unwrap();
    }
    assert_eq!(b_tsv.send().await.unwrap(), 5_000);

    let total: u64 = client
        .query_scalar("SELECT count() FROM batch_rich")
        .await
        .unwrap();
    assert_eq!(total, 10_000);

    let check_rows = client
        .query_all(
            "SELECT id, txt, arr, mp FROM batch_rich WHERE id IN (1, 100, 5001, 5100) ORDER BY id",
        )
        .await
        .unwrap();
    assert_eq!(
        check_rows[0]
            .get_by_name::<Option<String>>("txt")
            .unwrap()
            .as_deref(),
        Some("a\tb\nc\rd\\e'f\\N")
    );
    assert_eq!(
        check_rows[1].get_by_name::<Option<String>>("txt").unwrap(),
        None
    );
    assert_eq!(
        check_rows[2]
            .get_by_name::<Option<String>>("txt")
            .unwrap()
            .as_deref(),
        Some("tsv\tline\nret\rbs\\sq'")
    );
    assert_eq!(
        check_rows[2].get_value_by_name("arr").unwrap(),
        &Value::Array(vec![Value::from("it's"), Value::from("bin_ok")])
    );
    assert_eq!(
        check_rows[2].get_value_by_name("mp").unwrap(),
        &Value::Map(vec![(Value::from("m"), Value::Int(5001))])
    );
    assert_eq!(
        check_rows[3].get_by_name::<Option<String>>("txt").unwrap(),
        None
    );

    // 3. export_bytes / export_stream + insert_stream round-trip across 6 formats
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
        let exported = if idx % 2 == 0 {
            client
                .export_bytes(
                    "SELECT id, name, score FROM fmt_src ORDER BY id",
                    fmt,
                    QueryOptions::default().read_only(true),
                )
                .await
                .unwrap_or_else(|e| panic!("export_bytes({fmt}) failed: {e}"))
        } else {
            let mut stream = client
                .export_stream(
                    "SELECT id, name, score FROM fmt_src ORDER BY id",
                    fmt,
                    QueryOptions::default().read_only(true),
                )
                .await
                .unwrap_or_else(|e| panic!("export_stream({fmt}) failed: {e}"));
            let mut acc = Vec::new();
            while let Some(chunk) = stream.next_chunk().await.unwrap() {
                acc.extend_from_slice(&chunk);
            }
            acc
        };
        assert!(
            !exported.is_empty(),
            "exported bytes for {fmt} must be non-empty"
        );

        let dst = format!("fmt_dst_{idx}");
        client
            .exec(&format!(
                "CREATE TABLE {dst} (id UInt64, name String, score Int64) ORDER BY id"
            ))
            .await
            .unwrap();
        let body: ByteStream = Box::pin(VecByteStream(Some(Bytes::from(exported))));
        client
            .insert_stream(
                &format!("INSERT INTO {dst} (id, name, score)"),
                fmt,
                body,
                QueryOptions::default(),
            )
            .await
            .unwrap_or_else(|e| panic!("insert_stream({fmt}) failed: {e}"));

        let dst_rows = client
            .query_all(&format!("SELECT id, name, score FROM {dst} ORDER BY id"))
            .await
            .unwrap();
        assert_eq!(dst_rows.len(), 3, "row count mismatch for format {fmt}");
        assert_eq!(dst_rows[0].get_by_name::<String>("name").unwrap(), "alice");
        assert_eq!(dst_rows[1].get_by_name::<i64>("score").unwrap(), -50);
        assert_eq!(dst_rows[2].get_by_name::<u64>("id").unwrap(), 3);
    }

    // 4. Rows::from_stream rejects non-TSV and headerless TSV cleanly
    for bad_sql in [
        "SELECT 1 AS a FORMAT tsv",
        "SELECT 1 AS a FORMAT json_lines",
        "SELECT 1 AS a FORMAT csv",
        "SELECT 1 AS a FORMAT parquet",
        "SELECT 1 AS a FORMAT table",
    ] {
        let err = client.query(bad_sql).await.unwrap_err();
        assert!(
            matches!(err, Error::Protocol(_)),
            "expected Error::Protocol for {bad_sql:?}, got {err:?}"
        );
    }

    // 5. Streaming >= 20,000 rows with early drop/close followed immediately by another query
    client
        .exec("CREATE TABLE big_stream (id UInt64, pad String) ORDER BY id")
        .await
        .unwrap();
    let mut big_batch = client
        .prepare_batch("INSERT INTO big_stream (id, pad)", BatchOptions::default())
        .unwrap();
    let pad = "x".repeat(40);
    for i in 1u64..=25_000 {
        big_batch
            .append(&[Value::Uint(i), Value::from(pad.as_str())])
            .await
            .unwrap();
    }
    assert_eq!(big_batch.send().await.unwrap(), 25_000);

    // Early close after reading 5 rows
    let mut cur1 = client
        .query("SELECT id, pad FROM big_stream ORDER BY id")
        .await
        .unwrap();
    for expected in 1u64..=5 {
        let row = cur1.next_row().await.unwrap().unwrap();
        assert_eq!(row.get::<u64>(0).unwrap(), expected);
    }
    cur1.close().await;
    let quick1: u64 = client
        .query_scalar("SELECT count() FROM big_stream")
        .await
        .unwrap();
    assert_eq!(quick1, 25_000);

    // Early drop (without explicit close) after reading 3 rows
    {
        let mut cur2 = client
            .query("SELECT id, pad FROM big_stream ORDER BY id")
            .await
            .unwrap();
        for expected in 1u64..=3 {
            let row = cur2.next_row().await.unwrap().unwrap();
            assert_eq!(row.get::<u64>(0).unwrap(), expected);
        }
    }
    let quick2: u64 = client.query_scalar("SELECT 42").await.unwrap();
    assert_eq!(quick2, 42);
}

#[tokio::test]
async fn live_scenario5_sessions_use_db_prepare_execute_mvcc_tx_isolation_and_conflict_retry() {
    let Some(srv) = LiveServer::start(None).await else {
        return;
    };
    let client = Client::open_dsn(&format!("coordinatordb://{}/default", srv.addr)).unwrap();

    // 1. CREATE DATABASE + session USE db persistence + PREPARE / EXECUTE + session.close()
    client.exec("CREATE DATABASE analytics_s5").await.unwrap();
    let sess = client.new_session(SessionOptions::default()).unwrap();
    sess.exec("USE analytics_s5").await.unwrap();
    let cur_db: String = sess
        .query_scalar("SELECT current_database()")
        .await
        .unwrap();
    assert_eq!(cur_db, "analytics_s5");

    sess.exec("CREATE TABLE items (id UInt64, qty Int64) ORDER BY id")
        .await
        .unwrap();
    sess.exec("INSERT INTO items VALUES (1, 10), (2, 20), (3, 30)")
        .await
        .unwrap();

    // PREPARE / EXECUTE inside session (on the USE'd database!)
    sess.exec("PREPARE get_item AS SELECT qty FROM items WHERE id = $1")
        .await
        .unwrap();
    let q2: i64 = sess.query_scalar("EXECUTE get_item(2)").await.unwrap();
    assert_eq!(q2, 20);
    sess.exec("DEALLOCATE get_item").await.unwrap();
    sess.close().await.unwrap();
    assert!(sess.is_closed());
    assert!(matches!(
        sess.exec("SELECT 1").await.unwrap_err(),
        Error::SessionClosed
    ));

    // Verify the table actually lives in `analytics_s5`
    let ext_sum: i64 = client
        .query_scalar("SELECT sum(qty) FROM analytics_s5.items")
        .await
        .unwrap();
    assert_eq!(ext_sum, 60);

    // 2. MVCC Tx: read-your-own-writes, external isolation, savepoint, commit, error rollback
    client
        .exec("CREATE TABLE accounts (id UInt64, balance Int64) ORDER BY id")
        .await
        .unwrap();
    client
        .exec("INSERT INTO accounts VALUES (1, 100), (2, 200)")
        .await
        .unwrap();

    let ext_client = client.clone();
    client
        .tx(TxOptions::default(), move |tx| {
            let ext_client = ext_client.clone();
            async move {
                tx.exec("INSERT INTO accounts VALUES (3, 300)").await?;
                // Read-your-own-writes inside tx
                let inside: u64 = tx.query_scalar("SELECT count() FROM accounts").await?;
                assert_eq!(inside, 3);
                // External reader MUST NOT see uncommitted row (MVCC Snapshot Isolation)
                let outside: u64 = ext_client
                    .query_scalar("SELECT count() FROM accounts")
                    .await?;
                assert_eq!(outside, 2);

                tx.savepoint("sp_a").await?;
                tx.exec("INSERT INTO accounts VALUES (4, 400)").await?;
                let with_sp: u64 = tx.query_scalar("SELECT count() FROM accounts").await?;
                assert_eq!(with_sp, 4);
                tx.rollback_to("sp_a").await?;
                tx.release_savepoint("sp_a").await?;
                let after_rb: u64 = tx.query_scalar("SELECT count() FROM accounts").await?;
                assert_eq!(after_rb, 3);
                Ok(())
            }
        })
        .await
        .unwrap();

    // After commit, external reader sees 3 rows
    let after_commit: u64 = client
        .query_scalar("SELECT count() FROM accounts")
        .await
        .unwrap();
    assert_eq!(after_commit, 3);

    // Callback error triggers automatic ROLLBACK
    let cb_err = client
        .tx(TxOptions::default(), |tx| async move {
            tx.exec("INSERT INTO accounts VALUES (99, 999)").await?;
            Err::<(), _>(Error::Protocol("intentional abort".to_string()))
        })
        .await
        .unwrap_err();
    assert!(matches!(cb_err, Error::Protocol(_)));
    let after_abort: u64 = client
        .query_scalar("SELECT count() FROM accounts")
        .await
        .unwrap();
    assert_eq!(after_abort, 3);

    // 3. Real live TRANSACTION_CONFLICT (1110) with max_retries
    // Start tx1, read accounts, while external tx2 updates row 1 and commits before tx1 updates row 1!
    // tx1's first attempt hits TRANSACTION_CONFLICT, retries, and succeeds on attempt 2!
    let client_for_writer = client.clone();
    let attempts = std::sync::Arc::new(std::sync::atomic::AtomicU32::new(0));
    let attempts_cb = std::sync::Arc::clone(&attempts);
    client
        .tx(
            TxOptions {
                max_retries: 3,
                retry_base_delay: Duration::from_millis(10),
                retry_max_delay: Duration::from_millis(50),
                ..TxOptions::default()
            },
            move |tx| {
                let writer = client_for_writer.clone();
                let attempts_cb = std::sync::Arc::clone(&attempts_cb);
                async move {
                    let n = attempts_cb.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    let cur: i64 = tx
                        .query_scalar("SELECT balance FROM accounts WHERE id = 1")
                        .await?;
                    if n == 0 {
                        // Force a concurrent conflicting commit from outside while tx is open!
                        writer
                            .exec("UPDATE accounts SET balance = 150 WHERE id = 1")
                            .await?;
                    }
                    tx.exec_with(
                        "UPDATE accounts SET balance = ? WHERE id = 1",
                        QueryOptions::default().with_args([Value::Int(cur + 10)]),
                    )
                    .await?;
                    Ok(())
                }
            },
        )
        .await
        .unwrap();

    let final_bal: i64 = client
        .query_scalar("SELECT balance FROM accounts WHERE id = 1")
        .await
        .unwrap();
    // If server detected MVCC write-write conflict on attempt 0, attempt 1 read 150 and wrote 160!
    assert_eq!(
        attempts.load(std::sync::atomic::Ordering::SeqCst),
        2,
        "expected conflict retry (2 attempts)"
    );
    assert_eq!(final_bal, 160);

    // 4. Session::close() while live cursor is open -> cursor errors with Error::SessionClosed
    client
        .exec("CREATE TABLE live_abort_tbl (id UInt64, pad String) ORDER BY id")
        .await
        .unwrap();
    let mut ab = client
        .prepare_batch(
            "INSERT INTO live_abort_tbl (id, pad)",
            BatchOptions::default(),
        )
        .unwrap();
    let pad = "p".repeat(128);
    for i in 1u64..=3_000 {
        ab.append(&[Value::Uint(i), Value::from(pad.as_str())])
            .await
            .unwrap();
    }
    assert_eq!(ab.send().await.unwrap(), 3_000);

    let live_sess = client.new_session(SessionOptions::default()).unwrap();
    let mut live_cur = live_sess
        .query("SELECT id, pad FROM live_abort_tbl ORDER BY id")
        .await
        .unwrap();
    let first = live_cur.next_row().await.unwrap().unwrap();
    assert_eq!(first.get::<u64>(0).unwrap(), 1);
    live_sess.close().await.unwrap();
    // Draining past buffered bytes MUST surface Error::SessionClosed (not silent EOF!)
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
    assert!(
        saw_closed,
        "expected Error::SessionClosed when Session::close() aborted open cursor"
    );
}
