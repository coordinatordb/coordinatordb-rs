use coordinatordb::{Decimal, Error, SqlBuilder, SqlFragment, Value};

#[test]
fn fragment_basic_constructors_and_traits() {
    let empty = SqlFragment::empty();
    assert!(empty.is_empty());
    assert_eq!(empty.as_str(), "");
    assert_eq!(empty, SqlFragment::default());
    assert_eq!(format!("{empty}"), "");

    let raw = SqlFragment::raw("SELECT 1");
    assert!(!raw.is_empty());
    assert_eq!(raw.as_str(), "SELECT 1");
    assert_eq!(&*raw, "SELECT 1");
    let s_ref: &str = raw.as_ref();
    assert_eq!(s_ref, "SELECT 1");
    assert_eq!(format!("{raw}"), "SELECT 1");

    let owned: String = raw.clone().into();
    assert_eq!(owned, "SELECT 1");
    assert_eq!(raw.into_sql(), "SELECT 1");

    // Deref coercion works directly with `&str`-taking functions
    fn takes_str(sql: &str) -> usize {
        sql.len()
    }
    let frag = SqlFragment::raw("SELECT 42");
    assert_eq!(takes_str(&frag), 9);
}

#[test]
fn fragment_ident_quoting_and_validation() {
    assert_eq!(
        SqlFragment::ident("events").unwrap().as_str(),
        r#""events""#
    );
    assert_eq!(
        SqlFragment::ident("my col").unwrap().as_str(),
        r#""my col""#
    );
    // Must escape BOTH `\` and `"`
    assert_eq!(
        SqlFragment::ident(r#"a\"b"#).unwrap().as_str(),
        r#""a\\""b""#
    );
    assert_eq!(
        SqlFragment::ident(r#"foo\bar"#).unwrap().as_str(),
        r#""foo\\bar""#
    );
    assert_eq!(
        SqlFragment::ident(r#"quote"inside"#).unwrap().as_str(),
        r#""quote""inside""#
    );

    // Reject empty and whitespace-only identifiers
    assert!(matches!(
        SqlFragment::ident(""),
        Err(Error::InvalidConfig(_))
    ));
    assert!(matches!(
        SqlFragment::ident("   \t\n "),
        Err(Error::InvalidConfig(_))
    ));
}

#[test]
fn fragment_qualified_ident_quoting_and_validation() {
    let q = SqlFragment::qualified_ident(["default", "events"]).unwrap();
    assert_eq!(q.as_str(), r#""default"."events""#);

    let single = SqlFragment::qualified_ident(["events"]).unwrap();
    assert_eq!(single.as_str(), r#""events""#);

    let three = SqlFragment::qualified_ident(["db", r#"t\"1"#, "col"]).unwrap();
    assert_eq!(three.as_str(), r#""db"."t\\""1"."col""#);

    // Empty parts iterator or empty/whitespace segment rejected
    assert!(matches!(
        SqlFragment::qualified_ident::<_, &str>([]),
        Err(Error::InvalidConfig(_))
    ));
    assert!(matches!(
        SqlFragment::qualified_ident(["default", ""]),
        Err(Error::InvalidConfig(_))
    ));
    assert!(matches!(
        SqlFragment::qualified_ident(["  ", "events"]),
        Err(Error::InvalidConfig(_))
    ));
}

#[test]
fn fragment_value_and_list_formatting() {
    assert_eq!(SqlFragment::value(Value::Null).unwrap().as_str(), "NULL");
    assert_eq!(SqlFragment::value(true).unwrap().as_str(), "true");
    assert_eq!(SqlFragment::value(-42i64).unwrap().as_str(), "-42");
    assert_eq!(SqlFragment::value(99u64).unwrap().as_str(), "99");
    assert_eq!(
        SqlFragment::value("O'Reilly").unwrap().as_str(),
        r"'O\'Reilly'"
    );
    assert_eq!(
        SqlFragment::value(Decimal::parse("12.34").unwrap())
            .unwrap()
            .as_str(),
        "CAST('12.34' AS Decimal(4, 2))"
    );
    assert_eq!(
        SqlFragment::value(Option::<String>::None).unwrap().as_str(),
        "NULL"
    );

    // Invalid BigInt propagates InvalidConfig
    assert!(matches!(
        SqlFragment::value(Value::BigInt("not-a-number".into())),
        Err(Error::InvalidConfig(_))
    ));

    // List
    assert_eq!(SqlFragment::list([1u64, 2, 3]).unwrap().as_str(), "1, 2, 3");
    assert_eq!(
        SqlFragment::list(["a", "b'c", r"d\e"]).unwrap().as_str(),
        r"'a', 'b\'c', 'd\\e'"
    );
    assert_eq!(SqlFragment::list(["only"]).unwrap().as_str(), "'only'");

    // Empty list rejected
    assert!(matches!(
        SqlFragment::list(Vec::<u64>::new()),
        Err(Error::InvalidConfig(_))
    ));
}

#[test]
fn fragment_join_and_or_where_clause_precedence() {
    // join skips empty fragments
    let joined = SqlFragment::join(
        [
            SqlFragment::empty(),
            SqlFragment::raw("a"),
            SqlFragment::empty(),
            SqlFragment::raw("b"),
            SqlFragment::empty(),
        ],
        ", ",
    );
    assert_eq!(joined.as_str(), "a, b");
    assert!(SqlFragment::join([SqlFragment::empty(), SqlFragment::empty()], ", ").is_empty());

    // and / or: 0 non-empty -> empty
    assert!(SqlFragment::and([]).is_empty());
    assert!(SqlFragment::and([SqlFragment::empty()]).is_empty());
    assert!(SqlFragment::or([]).is_empty());
    assert!(SqlFragment::or([SqlFragment::empty()]).is_empty());

    // and / or: 1 non-empty -> unwrapped
    assert_eq!(
        SqlFragment::and([SqlFragment::empty(), SqlFragment::raw("x = 1")]).as_str(),
        "x = 1"
    );
    assert_eq!(
        SqlFragment::or([SqlFragment::raw("x = 1"), SqlFragment::empty()]).as_str(),
        "x = 1"
    );

    // and / or: >1 non-empty -> parenthesized to preserve precedence
    let or_branch = SqlFragment::or([SqlFragment::raw("a = 1"), SqlFragment::raw("b = 2")]);
    assert_eq!(or_branch.as_str(), "(a = 1) OR (b = 2)");

    let combined = SqlFragment::and([
        or_branch.clone(),
        SqlFragment::empty(),
        SqlFragment::raw("c = 3"),
    ]);
    assert_eq!(combined.as_str(), "((a = 1) OR (b = 2)) AND (c = 3)");

    let nested_or = SqlFragment::or([
        SqlFragment::and([SqlFragment::raw("a = 1"), SqlFragment::raw("b = 2")]),
        SqlFragment::raw("c = 3"),
    ]);
    assert_eq!(nested_or.as_str(), "((a = 1) AND (b = 2)) OR (c = 3)");

    // where_clause
    assert!(SqlFragment::where_clause([]).is_empty());
    assert!(SqlFragment::where_clause([SqlFragment::empty()]).is_empty());
    assert_eq!(
        SqlFragment::where_clause([SqlFragment::raw("active = true")]).as_str(),
        "WHERE active = true"
    );
    assert_eq!(
        SqlFragment::where_clause([or_branch, SqlFragment::raw("active = true")]).as_str(),
        "WHERE ((a = 1) OR (b = 2)) AND (active = true)"
    );
}

#[test]
fn builder_fluent_and_multistep_usage() {
    // Single-expression fluent chain
    let q = SqlBuilder::new()
        .push("SELECT ")
        .push_ident("id")
        .push(", ")
        .push_ident("kind")
        .push(" FROM ")
        .push_qualified_ident(["analytics", "events"])
        .push(" WHERE ")
        .push_ident("kind")
        .push(" IN (")
        .push_list(["buy", "refund"])
        .push(") AND ")
        .push_ident("id")
        .push(" >= ")
        .push_value(10u64)
        .build()
        .unwrap();

    assert_eq!(
        q.as_str(),
        r#"SELECT "id", "kind" FROM "analytics"."events" WHERE "kind" IN ('buy', 'refund') AND "id" >= 10"#
    );

    // Multi-step conditional construction with from_raw, push_fragment (owned & borrowed), push_where
    let mut b = SqlBuilder::from_raw("SELECT ");
    assert!(!b.is_empty());
    let col_frag = SqlFragment::ident("name").unwrap();
    b.push_fragment(&col_frag)
        .push(" FROM ")
        .push_fragment(SqlFragment::ident("users").unwrap());

    // push_where with only empty conditions adds nothing (no trailing space!)
    b.push_where([SqlFragment::empty()]);
    assert_eq!(b.build().unwrap().as_str(), r#"SELECT "name" FROM "users""#);

    // push_where auto-inserts a single space when preceding SQL doesn't end with whitespace
    let c1 = SqlBuilder::new()
        .push_ident("role")
        .push(" = ")
        .push_value("admin")
        .build()
        .unwrap();
    let c2 = SqlBuilder::new()
        .push_ident("active")
        .push(" = ")
        .push_value(true)
        .build()
        .unwrap();
    b.push_where([c1, c2]);
    let built = b.into_fragment().unwrap();
    assert_eq!(
        built.as_str(),
        r#"SELECT "name" FROM "users" WHERE ("role" = 'admin') AND ("active" = true)"#
    );

    // push_where does not double-space if preceding SQL already ends with space
    let no_double_space = SqlBuilder::from_raw("SELECT * FROM t ")
        .push_where([SqlFragment::raw("x = 1")])
        .build()
        .unwrap();
    assert_eq!(no_double_space.as_str(), "SELECT * FROM t WHERE x = 1");

    // push_and / push_or
    let bool_q = SqlBuilder::from_raw("SELECT * FROM t WHERE ")
        .push_and([
            SqlBuilder::new()
                .push_or([SqlFragment::raw("a = 1"), SqlFragment::raw("b = 2")])
                .build()
                .unwrap(),
            SqlFragment::raw("c = 3"),
        ])
        .build()
        .unwrap();
    assert_eq!(
        bool_q.as_str(),
        "SELECT * FROM t WHERE ((a = 1) OR (b = 2)) AND (c = 3)"
    );
}

#[test]
fn builder_defers_and_preserves_first_error() {
    let mut b = SqlBuilder::new();
    assert!(b.is_empty());
    b.push("SELECT ")
        .push_ident("") // first error: empty identifier
        .push(" FROM ")
        .push_list(Vec::<u64>::new()) // second error: ignored because first error is kept
        .push(" WHERE 1=1");

    let err1 = b.build().unwrap_err();
    match &err1 {
        Error::InvalidConfig(msg) => assert!(msg.contains("identifier"), "got: {msg}"),
        other => panic!("expected InvalidConfig, got {other:?}"),
    }

    let err2 = b.into_fragment().unwrap_err();
    match &err2 {
        Error::InvalidConfig(msg) => assert!(msg.contains("identifier"), "got: {msg}"),
        other => panic!("expected InvalidConfig, got {other:?}"),
    }

    // Empty qualified ident deferred error
    let q_err = SqlBuilder::new()
        .push("SELECT * FROM ")
        .push_qualified_ident::<_, &str>([])
        .build()
        .unwrap_err();
    assert!(matches!(q_err, Error::InvalidConfig(_)));

    // Empty list deferred error
    let l_err = SqlBuilder::new()
        .push("SELECT * FROM t WHERE id IN (")
        .push_list(Vec::<i64>::new())
        .push(")")
        .build()
        .unwrap_err();
    assert!(matches!(l_err, Error::InvalidConfig(_)));
}

#[test]
fn injection_payloads_are_neutralized() {
    // 1. Backslash + double-quote breakout attempt in identifier
    let evil_ident = r#"users\"; DROP TABLE accounts; --"#;
    let frag = SqlBuilder::new()
        .push("SELECT * FROM ")
        .push_ident(evil_ident)
        .build()
        .unwrap();
    assert_eq!(
        frag.as_str(),
        r#"SELECT * FROM "users\\"" ; DROP TABLE accounts; --""#.replace("\"\" ;", "\"\";")
    );
    // Exact check: every `\` became `\\` and every `"` became `""`
    assert_eq!(
        frag.as_str(),
        r#"SELECT * FROM "users\\""; DROP TABLE accounts; --""#
    );

    // 2. Single-quote + backslash + NUL + newline breakout attempt in string value
    let evil_val = "admin\\' OR 1=1; DROP TABLE users; --\n\0";
    let val_frag = SqlBuilder::new()
        .push("SELECT * FROM users WHERE name = ")
        .push_value(evil_val)
        .build()
        .unwrap();
    assert_eq!(
        val_frag.as_str(),
        r"SELECT * FROM users WHERE name = 'admin\\\' OR 1=1; DROP TABLE users; --\n\0'"
    );

    // 3. Injection payload inside IN (...) list
    let list_frag = SqlBuilder::new()
        .push("SELECT * FROM users WHERE name IN (")
        .push_list(["safe", "') OR ('1'='1"])
        .push(")")
        .build()
        .unwrap();
    assert_eq!(
        list_frag.as_str(),
        r"SELECT * FROM users WHERE name IN ('safe', '\') OR (\'1\'=\'1')"
    );
}
