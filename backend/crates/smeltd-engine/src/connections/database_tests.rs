//! Tests of opening connections. Servers are reached in the e2e tests;
//! here SQLite runs for real and the others are only configured.

use std::collections::BTreeMap;

use super::config::{Connection, Driver, PoolConfig, SslMode};
use super::database::{Database, Pool};
use crate::dialect::Dialect;

/// A connection of `driver` to `database` on `localhost` as `etl`
/// (BigQuery's in dataset `sales`, which it needs).
fn conn(driver: Driver, database: &str) -> Connection {
    let mut options = BTreeMap::new();
    if driver == Driver::Bigquery {
        options.insert("dataset".into(), "sales".into());
    }
    Connection {
        name: Some("shop".into()),
        driver,
        host: Some("localhost".into()),
        port: None,
        database: database.into(),
        user: Some("etl".into()),
        password: Some("dummy-pass".into()),
        sslmode: SslMode::default(),
        options,
        pool: PoolConfig::default(),
    }
}

/// Every server type opens lazily: no server is needed until first use.
#[tokio::test]
async fn opens_lazily() {
    for (d, want, addr) in [
        (Driver::Postgres, Dialect::Postgres, "localhost:5432"),
        (Driver::Mysql, Dialect::Mysql, "localhost:3306"),
        (Driver::Mariadb, Dialect::Mysql, "localhost:3306"),
        (Driver::Sqlserver, Dialect::Sqlserver, "localhost:1433"),
        (Driver::Clickhouse, Dialect::Clickhouse, "localhost:8123"),
        (Driver::Snowflake, Dialect::Snowflake, "localhost:443"),
        (Driver::Bigquery, Dialect::Bigquery, "localhost:443"),
    ] {
        let db = Database::open(&conn(d, "shop")).expect("test value");
        assert_eq!(db.dialect, want);
        assert_eq!(db.address, addr);
        assert_eq!(db.label, "connection \"shop\"");
        let shown = format!("{db:?}");
        assert!(!shown.contains("dummy-pass"), "{shown}");
        db.close().await;
    }
}

/// Every sslmode maps for every driver.
#[tokio::test]
async fn maps_every_sslmode() {
    for mode in [
        SslMode::Disable,
        SslMode::Allow,
        SslMode::Prefer,
        SslMode::Require,
        SslMode::VerifyCa,
        SslMode::VerifyFull,
    ] {
        for d in [
            Driver::Postgres,
            Driver::Mysql,
            Driver::Sqlserver,
            Driver::Clickhouse,
            Driver::Snowflake,
            Driver::Bigquery,
        ] {
            let mut c = conn(d, "shop");
            c.sslmode = mode;
            assert!(Database::open(&c).is_ok(), "{d:?} {mode:?}");
        }
    }
}

/// Known options are taken; unknown ones point at their key.
#[tokio::test]
async fn checks_options() {
    let with = |d, k: &str| {
        let mut c = conn(d, "shop");
        c.options.insert(k.into(), "x".into());
        Database::open(&c)
    };
    assert!(with(Driver::Postgres, "search_path").is_ok());
    assert!(with(Driver::Mysql, "charset").is_ok());
    assert!(with(Driver::Mysql, "timezone").is_ok());
    assert!(with(Driver::Sqlserver, "instance").is_ok());
    assert!(with(Driver::Sqlserver, "application_name").is_ok());
    assert!(with(Driver::Clickhouse, "max_execution_time").is_ok());
    for k in ["account", "schema", "warehouse", "role"] {
        assert!(with(Driver::Snowflake, k).is_ok(), "{k}");
    }
    for k in ["dataset", "location"] {
        assert!(with(Driver::Bigquery, k).is_ok(), "{k}");
    }
    for (d, k) in [
        (Driver::Mysql, "bogus"),
        (Driver::Sqlserver, "bogus"),
        (Driver::Sqlite, "bad key;"),
        (Driver::Sqlite, ""),
        (Driver::Clickhouse, "a&b"),
        (Driver::Snowflake, "bogus"),
        (Driver::Bigquery, "bogus"),
    ] {
        let e = with(d, k).expect_err("should fail");
        assert!(e.summary.contains("isn't known"), "{}", e.summary);
        let want = smeltd_core::KeyPath::root().key("options").key(k);
        assert_eq!(e.location.path.expect("test value"), want);
    }
}

/// A connection with problems doesn't open; the first problem is named.
#[test]
fn refuses_bad_connections() {
    let mut c = conn(Driver::Postgres, "shop");
    c.host = None;
    c.pool.max = 0;
    let e = Database::open(&c).expect_err("should fail");
    assert!(
        e.summary.starts_with("connection \"shop\": "),
        "{}",
        e.summary
    );
    assert_eq!(e.location.path.expect("test value").to_string(), "host");
    let mut c = conn(Driver::Mysql, "shop");
    c.pool.max = 0;
    let e = Database::open(&c).expect_err("should fail");
    assert_eq!(e.location.path.expect("test value").to_string(), "pool.max");
}

/// SQLite runs for real: the file is created and pragmas apply.
#[tokio::test]
async fn opens_sqlite() {
    let dir = std::env::temp_dir().join(format!("smeltd-conn-sqlite-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("test value");
    let file = dir.join("a.db");
    let mut c = conn(Driver::Sqlite, file.to_str().expect("test value"));
    c.options.insert("journal_mode".into(), "WAL".into());
    let db = Database::open(&c).expect("test value");
    assert_eq!(db.address, file.to_str().expect("test value"));
    let Pool::Sqlite(pool) = &db.pool else {
        panic!("not sqlite")
    };
    let (mode,): (String,) = sqlx::query_as("PRAGMA journal_mode")
        .fetch_one(pool)
        .await
        .expect("test value");
    assert_eq!(mode.to_lowercase(), "wal");
    db.close().await;
    assert!(file.exists());
    let _ = std::fs::remove_dir_all(&dir);
}

/// Failures name the database and keep the driver's words as detail.
#[tokio::test]
async fn names_failures() {
    let db = Database::open(&conn(Driver::Mysql, "shop")).expect("test value");
    let e = db.fail("Can't connect", "refused");
    assert_eq!(
        e.summary,
        "Can't connect (connection \"shop\" at localhost:3306)."
    );
    assert_eq!(e.detail.as_deref(), Some("refused"));
}

/// A server that isn't there fails within the acquire timeout.
#[tokio::test]
async fn sqlserver_fails_without_server() {
    let mut c = conn(Driver::Sqlserver, "shop");
    c.port = Some(1);
    c.pool.acquire_timeout = 1;
    let db = Database::open(&c).expect("test value");
    let Pool::Sqlserver(pool) = &db.pool else {
        panic!("not sqlserver")
    };
    assert!(pool.get().await.is_err());
}
