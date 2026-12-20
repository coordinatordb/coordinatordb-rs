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
    Auth, BatchOptions, Client, CoordinatorDate, CoordinatorDateTime, Decimal, Error, ErrorCode,
    Format, Options, QueryOptions, SessionOptions, TxOptions, Uuid, Value,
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
    client.ping().await.unwrap();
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
    fo_client.ping().await.unwrap();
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

    // Wrong credentials -> 401 AUTHENTICATION_FAILED (1098)
    let mut bad_opts = Options::new(&srv.addr);
    bad_opts.auth = Auth::new("analyst", "wrong");
    let bad_client = Client::open(bad_opts).unwrap();
    let err = bad_client.ping().await.unwrap_err();
    assert!(
        err.is_code(ErrorCode::AUTHENTICATION_FAILED),
        "expected AUTHENTICATION_FAILED (1098), got {err:?}"
    );

    // Anonymous query -> 401 AUTHENTICATION_REQUIRED (1097)
    let anon_client = Client::open(Options::new(&srv.addr)).unwrap();
    let anon_err = anon_client
        .query_scalar::<u64>("SELECT 1")
        .await
        .unwrap_err();
    assert!(
        anon_err.is_code(ErrorCode::AUTHENTICATION_REQUIRED),
        "expected AUTHENTICATION_REQUIRED (1097), got {anon_err:?}"
    );

    // Valid credentials -> ping & query succeed
    let mut good_opts = Options::new(&srv.addr);
    good_opts.auth = Auth::new("analyst", "s3cr3t-rs-pass!");
    let good_client = Client::open(good_opts).unwrap();
    good_client.ping().await.unwrap();
    let user: String = good_client
        .query_scalar_with(
            "SELECT current_user()",
            QueryOptions::default().read_only(true),
        )
        .await
        .unwrap();
    assert_eq!(user, "analyst");
}
