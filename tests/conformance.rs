//! Conformance test suite verifying 100% parity with `spec/error_codes.json`,
//! `spec/formats.json`, and `spec/conformance.json` (CoordinatorDB Client Contract v2.0).

use std::fs;
use std::path::PathBuf;
use std::time::{Duration, SystemTime};

use coordinatordb::sql::{
    count_placeholders, format_http_param, format_sql_literal, is_read_only_query, is_result_query,
    parse_use_database, prepare_for_format, quote_identifier,
};
use coordinatordb::tsv::unescape_tsv_bytes;
use coordinatordb::{
    parse_dsn, parse_retry_after, parse_server_error, ColumnType, CoordinatorDate,
    CoordinatorDateTime, Decimal, Error, ErrorCode, Format, ServerErrorKind, Uuid, Value,
};
use serde_json::Value as JsonValue;

fn spec_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("spec")
}

fn load_spec_json(file: &str) -> JsonValue {
    let path = spec_dir().join(file);
    let raw = fs::read_to_string(&path).expect("failed reading spec json");
    serde_json::from_str(&raw).expect("invalid spec json")
}

#[test]
fn matches_all_147_error_codes_and_metadata() {
    let doc = load_spec_json("error_codes.json");
    assert_eq!(doc["spec_version"].as_str(), Some("2.0.0"));
    let list = doc["codes"].as_array().expect("codes array");
    assert_eq!(ErrorCode::ALL.len(), list.len());

    for entry in list {
        let code = entry["code"].as_i64().unwrap() as i32;
        let name = entry["name"].as_str().unwrap();
        let category = entry["category"].as_str().unwrap();
        let http_status = entry["http_status"].as_u64().unwrap() as u16;
        let retryable = entry["retryable"].as_bool().unwrap();

        let ec = ErrorCode(code);
        assert!(ErrorCode::ALL.contains(&ec), "missing code {code} ({name})");
        assert_eq!(ec.name(), name, "name mismatch for code {code}");
        assert_eq!(ec.category(), category, "category mismatch for code {code}");
        assert_eq!(
            ec.http_status(),
            http_status,
            "http_status mismatch for code {code}"
        );
        assert_eq!(
            ec.is_retryable(),
            retryable,
            "retryable mismatch for code {code}"
        );
    }
}

#[test]
fn matches_all_23_formats_and_capabilities() {
    let doc = load_spec_json("formats.json");
    assert_eq!(doc["spec_version"].as_str(), Some("2.0.0"));
    let list = doc["formats"].as_array().expect("formats array");
    assert_eq!(Format::ALL.len(), list.len());

    for entry in list {
        let name = entry["name"].as_str().unwrap();
        let is_input = entry["is_input"].as_bool().unwrap();
        let is_output = entry["is_output"].as_bool().unwrap();
        let content_type = entry["content_type"].as_str().unwrap();
        let header_mode = entry["header_mode"].as_str().unwrap();
        let has_header = entry["has_header"].as_bool().unwrap();
        let supports_random_access = entry["supports_random_access"].as_bool().unwrap();
        let has_external_schema = entry["has_external_schema"].as_bool().unwrap();

        let fmt = Format::from_name(name).unwrap_or_else(|| panic!("missing format {name}"));
        assert_eq!(fmt.as_str(), name);
        assert_eq!(fmt.is_input(), is_input, "is_input mismatch for {name}");
        assert_eq!(fmt.is_output(), is_output, "is_output mismatch for {name}");
        assert_eq!(
            fmt.content_type(),
            content_type,
            "content_type mismatch for {name}"
        );
        assert_eq!(
            fmt.header_mode().as_str(),
            header_mode,
            "header_mode mismatch for {name}"
        );
        assert_eq!(
            fmt.has_header(),
            has_header,
            "has_header mismatch for {name}"
        );
        assert_eq!(
            fmt.supports_random_access(),
            supports_random_access,
            "supports_random_access mismatch for {name}"
        );
        assert_eq!(
            fmt.has_external_schema(),
            has_external_schema,
            "has_external_schema mismatch for {name}"
        );
    }
}

#[test]
fn passes_all_conformance_golden_vectors() {
    let doc = load_spec_json("conformance.json");
    assert_eq!(doc["spec_version"].as_str(), Some("2.0.0"));

    // 1. Valid DSNs
    for case in doc["dsn_valid"].as_array().unwrap() {
        let name = case["name"].as_str().unwrap();
        let dsn = case["dsn"].as_str().unwrap();
        let exp = &case["expected"];

        let opts = parse_dsn(dsn).unwrap_or_else(|e| panic!("dsn_valid[{name}] failed: {e}"));
        let eps = opts.resolve_endpoints().expect("resolve_endpoints");
        let first = &eps[0];

        assert_eq!(
            first.scheme,
            exp["scheme"].as_str().unwrap(),
            "{name}: scheme"
        );
        assert_eq!(first.host, exp["host"].as_str().unwrap(), "{name}: host");
        assert_eq!(
            first.port,
            exp["port"].as_u64().unwrap() as u16,
            "{name}: port"
        );
        assert_eq!(
            opts.database,
            exp["database"].as_str().unwrap(),
            "{name}: database"
        );
        assert_eq!(
            opts.auth.username,
            exp["user"].as_str().unwrap(),
            "{name}: user"
        );
        assert_eq!(
            opts.auth.password,
            exp["password"].as_str().unwrap(),
            "{name}: password"
        );
        assert_eq!(
            opts.tls.enabled,
            exp["ssl"].as_bool().unwrap(),
            "{name}: ssl"
        );
        assert_eq!(
            opts.tls.verify,
            exp["ssl_verify"].as_bool().unwrap(),
            "{name}: ssl_verify"
        );
        assert_eq!(
            opts.connect_timeout.as_millis() as u64,
            exp["connect_timeout_ms"].as_u64().unwrap(),
            "{name}: connect_timeout_ms"
        );
        let q_ms = opts
            .query_timeout
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        assert_eq!(
            q_ms,
            exp["query_timeout_ms"].as_u64().unwrap(),
            "{name}: query_timeout_ms"
        );
        assert_eq!(
            opts.session_timeout_secs,
            exp["session_timeout_sec"].as_u64().unwrap(),
            "{name}: session_timeout_sec"
        );
        assert_eq!(
            opts.read_only,
            exp["read_only"].as_bool().unwrap(),
            "{name}: read_only"
        );
        assert_eq!(
            opts.path_prefix,
            exp["path_prefix"].as_str().unwrap(),
            "{name}: path_prefix"
        );
        if let Some(cn) = exp.get("client_name").and_then(|v| v.as_str()) {
            assert_eq!(opts.client_name, cn, "{name}: client_name");
        }
        if let Some(exp_eps) = exp.get("endpoints").and_then(|v| v.as_array()) {
            let actual: Vec<String> = eps.iter().map(|e| e.authority()).collect();
            let expected: Vec<String> = exp_eps
                .iter()
                .map(|v| v.as_str().unwrap().to_string())
                .collect();
            assert_eq!(actual, expected, "{name}: endpoints");
        }
    }

    // 2. Invalid DSNs
    for item in doc["dsn_invalid"].as_array().unwrap() {
        let dsn = item.as_str().unwrap();
        assert!(
            parse_dsn(dsn).is_err(),
            "dsn_invalid should have failed: {dsn}"
        );
    }

    // 3. Server errors
    for case in doc["server_errors"].as_array().unwrap() {
        let status = case["http_status"].as_u64().unwrap() as u16;
        let body = case["body"].as_str().unwrap();
        let err = parse_server_error(status, body, None);
        assert_eq!(err.code.0, case["expected_code"].as_i64().unwrap() as i32);
        assert_eq!(err.name, case["expected_name"].as_str().unwrap());
        assert_eq!(err.message, case["expected_message"].as_str().unwrap());
        assert_eq!(
            err.is_retryable(),
            case["expected_retryable"].as_bool().unwrap()
        );
    }

    // 3b. Typed server error subtypes (`error_subtypes`)
    for case in doc["error_subtypes"].as_array().unwrap() {
        let status = case["http_status"].as_u64().unwrap() as u16;
        let body = case["body"].as_str().unwrap();
        let expected_code = case["expected_code"].as_i64().unwrap() as i32;
        let expected_name = case["expected_name"].as_str().unwrap();
        let expected_subtype = case["expected_subtype"].as_str().unwrap();

        let srv = parse_server_error(status, body, None);
        assert_eq!(srv.code.0, expected_code, "code mismatch for {body:?}");
        assert_eq!(srv.name, expected_name, "name mismatch for {body:?}");
        assert_eq!(
            srv.kind().as_str(),
            expected_subtype,
            "kind mismatch for status={status} body={body:?}"
        );
        assert_eq!(srv.subtype(), srv.kind());

        let err = Error::Server(srv.clone());
        assert_eq!(err.server_kind(), Some(srv.kind()));
        assert_eq!(
            err.is_authentication(),
            expected_subtype == "authentication"
        );
        assert_eq!(err.is_permission(), expected_subtype == "permission");
        assert_eq!(
            err.is_transaction_conflict(),
            expected_subtype == "transaction_conflict"
        );
        assert_eq!(
            err.is_constraint_violation(),
            expected_subtype == "constraint_violation"
        );
        assert_eq!(err.is_rate_limit(), expected_subtype == "rate_limit");
        assert_eq!(
            err.is_cluster_failover(),
            expected_subtype == "cluster_failover"
        );
        assert_eq!(err.is_sql(), expected_subtype == "sql");
        assert_eq!(err.is_coordinator(), expected_subtype == "coordinator");

        let expected_kind = match expected_subtype {
            "authentication" => ServerErrorKind::Authentication,
            "permission" => ServerErrorKind::Permission,
            "transaction_conflict" => ServerErrorKind::TransactionConflict,
            "constraint_violation" => ServerErrorKind::ConstraintViolation,
            "rate_limit" => ServerErrorKind::RateLimit,
            "cluster_failover" => ServerErrorKind::ClusterFailover,
            "sql" => ServerErrorKind::Sql,
            "coordinator" => ServerErrorKind::Coordinator,
            other => panic!("unexpected subtype in conformance.json: {other}"),
        };
        assert_eq!(srv.kind(), expected_kind);
    }

    // 4. Column types
    for case in doc["column_types"].as_array().unwrap() {
        let raw = case["raw"].as_str().unwrap();
        let ct = ColumnType::parse("c", raw);
        assert_eq!(
            ct.base_type,
            case["base_type"].as_str().unwrap(),
            "raw={raw}"
        );
        assert_eq!(
            ct.nullable,
            case["nullable"].as_bool().unwrap(),
            "raw={raw}"
        );
        assert_eq!(
            ct.precision,
            case["precision"].as_u64().unwrap() as u32,
            "raw={raw}"
        );
        assert_eq!(
            ct.scale,
            case["scale"].as_u64().unwrap() as u32,
            "raw={raw}"
        );
        assert_eq!(
            ct.is_string_tsv(),
            case["string_tsv"].as_bool().unwrap(),
            "raw={raw}"
        );
        if let Some(tz) = case.get("timezone").and_then(|v| v.as_str()) {
            assert_eq!(ct.timezone, tz, "raw={raw}");
        }
    }

    // 5. TSV unescaping
    for case in doc["tsv_unescape"].as_array().unwrap() {
        let raw = case["raw"].as_str().unwrap();
        let unescape_q = case["unescape_single_quote"].as_bool().unwrap();
        let expected = case["expected"].as_str().unwrap();
        let actual = unescape_tsv_bytes(raw.as_bytes(), unescape_q);
        assert_eq!(String::from_utf8(actual).unwrap(), expected, "raw={raw}");
    }

    // 6. SQL result & read-only classification
    for case in doc["sql_result_queries"].as_array().unwrap() {
        let sql = case["sql"].as_str().unwrap();
        assert_eq!(
            is_result_query(sql),
            case["is_result"].as_bool().unwrap(),
            "is_result for {sql:?}"
        );
        assert_eq!(
            is_read_only_query(sql),
            case["is_read_only"].as_bool().unwrap(),
            "is_read_only for {sql:?}"
        );
    }

    // 7. SQL placeholder counting
    for case in doc["sql_placeholders"].as_array().unwrap() {
        let sql = case["sql"].as_str().unwrap();
        let expected = case["expected_count"].as_u64().unwrap() as usize;
        assert_eq!(
            count_placeholders(sql),
            expected,
            "placeholders for {sql:?}"
        );
    }

    // 8. USE <db> detection
    for case in doc["sql_use_database"].as_array().unwrap() {
        let sql = case["sql"].as_str().unwrap();
        let expected = case["expected"].as_str().unwrap();
        let actual = parse_use_database(sql).unwrap_or_default();
        assert_eq!(actual, expected, "parse_use_database for {sql:?}");
    }

    // 9. prepare_for_format
    for case in doc["sql_prepare_format"].as_array().unwrap() {
        let sql = case["sql"].as_str().unwrap();
        let fmt = Format::from_name(case["format"].as_str().unwrap()).unwrap();
        let expected = case["expected"].as_str().unwrap();
        assert_eq!(
            prepare_for_format(sql, fmt),
            expected,
            "prepare_for_format for {sql:?}"
        );
    }

    // 10. quote_identifier (including SQL-injection vector!)
    for case in doc["quote_identifier"].as_array().unwrap() {
        let raw = case["raw"].as_str().unwrap();
        let expected = case["expected"].as_str().unwrap();
        assert_eq!(quote_identifier(raw), expected, "quote_identifier({raw:?})");
    }

    // 11. SQL literal encoding
    for case in doc["sql_literal_encoding"].as_array().unwrap() {
        let val = decode_conformance_value(case);
        let expected = case["expected"].as_str().unwrap();
        let actual = format_sql_literal(&val).expect("format_sql_literal");
        assert_eq!(
            actual, expected,
            "sql_literal_encoding kind={}",
            case["kind"]
        );
    }

    // 12. HTTP param encoding
    for case in doc["http_param_encoding"].as_array().unwrap() {
        let val = decode_conformance_value(case);
        let expected = case["expected"].as_str().unwrap();
        let actual = format_http_param(&val).expect("format_http_param");
        assert_eq!(
            actual, expected,
            "http_param_encoding kind={}",
            case["kind"]
        );
    }

    // 13. Retry-After header parsing
    for case in doc["retry_after"].as_array().unwrap() {
        let header = case["header"].as_str().unwrap();
        let expected = case["expected_ms"].as_u64().map(Duration::from_millis);
        let actual = parse_retry_after(header, SystemTime::UNIX_EPOCH);
        assert_eq!(actual, expected, "retry_after header={header:?}");
    }
}

fn decode_conformance_value(case: &JsonValue) -> Value {
    match case["kind"].as_str().unwrap() {
        "null" => Value::Null,
        "bool" => Value::Bool(case["value"].as_bool().unwrap()),
        "int64" => Value::Int(case["value"].as_str().unwrap().parse().unwrap()),
        "uint64" => Value::Uint(case["value"].as_str().unwrap().parse().unwrap()),
        "int128" => Value::Int128(case["value"].as_str().unwrap().parse().unwrap()),
        "uint128" => Value::Uint128(case["value"].as_str().unwrap().parse().unwrap()),
        "uint256" => Value::BigInt(case["value"].as_str().unwrap().to_string()),
        "float64_nan" => Value::Float64(f64::NAN),
        "float64_pos_inf" => Value::Float64(f64::INFINITY),
        "float64_neg_inf" => Value::Float64(f64::NEG_INFINITY),
        "decimal" => Value::Decimal(Decimal::parse(case["value"].as_str().unwrap()).unwrap()),
        "string" => Value::String(case["value"].as_str().unwrap().to_string()),
        "bytes_hex" => {
            let hex = case["value"].as_str().unwrap();
            let mut bytes = Vec::with_capacity(hex.len() / 2);
            for i in (0..hex.len()).step_by(2) {
                bytes.push(u8::from_str_radix(&hex[i..i + 2], 16).unwrap());
            }
            Value::Bytes(bytes)
        }
        "date" => Value::Date(CoordinatorDate::parse(case["value"].as_str().unwrap()).unwrap()),
        "datetime_utc" => {
            Value::DateTime(CoordinatorDateTime::parse(case["value"].as_str().unwrap()).unwrap())
        }
        "uuid" => Value::Uuid(Uuid::parse(case["value"].as_str().unwrap()).unwrap()),
        "array_int64" => Value::Array(
            case["value"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| Value::Int(v.as_i64().unwrap()))
                .collect(),
        ),
        "array_string" => Value::Array(
            case["value"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| Value::String(v.as_str().unwrap().to_string()))
                .collect(),
        ),
        "map_string_int64" => {
            let obj = case["value"].as_object().unwrap();
            let mut pairs: Vec<(String, i64)> = obj
                .iter()
                .map(|(k, v)| (k.clone(), v.as_i64().unwrap()))
                .collect();
            pairs.sort_by(|a, b| a.0.cmp(&b.0));
            Value::Map(
                pairs
                    .into_iter()
                    .map(|(k, v)| (Value::String(k), Value::Int(v)))
                    .collect(),
            )
        }
        other => panic!("unsupported conformance value kind: {other}"),
    }
}

#[test]
fn stays_byte_for_byte_synced_with_canonical_spec_when_present() {
    let canonical = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .join("coordinatordb-go")
        .join("spec");
    if !canonical.exists() {
        return;
    }
    for fname in [
        "CLIENT_CONTRACT.md",
        "error_codes.json",
        "formats.json",
        "conformance.json",
    ] {
        let local = fs::read(spec_dir().join(fname)).expect("local spec missing");
        let canon = fs::read(canonical.join(fname)).expect("canonical spec missing");
        assert_eq!(local, canon, "spec drift detected in {fname}");
    }
}
