//! Unit and Podman testcontainers E2E tests for `postgres_cdc` and `mysql_cdc`.

use std::path::PathBuf;
use std::time::Duration;

use mysql_cdc::events::row_events::mysql_value::{Date, DateTime, MySqlValue};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use crate::checkpoint::CheckpointStore;
use crate::registry::NodeSpec;
use crate::report::RunStatus;
use crate::{Registry, RunContext};

use super::envelope::CdcOp;
use super::mysql::{MysqlCdc, mysql_value_to_json};
use super::postgres::{PostgresCdc, matches_table_filter, parse_test_decoding_line};

/// Creates a fresh temporary folder for one CDC E2E test.
fn folder(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("smeltd-cdc-{name}-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir_all(&dir).expect("create test dir");
    dir
}

#[test]
fn parses_postgres_test_decoding_insert_update_delete_and_escapes() {
    assert!(parse_test_decoding_line("shop", "0/1", "BEGIN 100").is_none());
    assert!(parse_test_decoding_line("shop", "0/2", "COMMIT 100").is_none());

    let ins = parse_test_decoding_line(
        "shop",
        "0/16B3748",
        "table public.orders: INSERT: id[integer]:42 city[text]:'O''Hare' active[boolean]:true note[text]:null",
    )
    .expect("parse insert");
    assert_eq!(ins.op, CdcOp::Create);
    assert_eq!(ins.source.schema.as_deref(), Some("public"));
    assert_eq!(ins.source.table, "orders");
    assert_eq!(ins.source.lsn.as_deref(), Some("0/16B3748"));
    let after = ins.after.expect("after");
    assert_eq!(after.get("id"), Some(&json!(42)));
    assert_eq!(after.get("city"), Some(&json!("O'Hare")));
    assert_eq!(after.get("active"), Some(&json!(true)));
    assert_eq!(after.get("note"), Some(&Value::Null));

    let upd = parse_test_decoding_line(
        "shop",
        "0/16B3790",
        "table public.orders: UPDATE: old-key: id[integer]:42 city[text]:'Jakarta' new-tuple: id[integer]:42 city[text]:'Bandung'",
    )
    .expect("parse update");
    assert_eq!(upd.op, CdcOp::Update);
    assert_eq!(
        upd.before.as_ref().and_then(|m| m.get("city")),
        Some(&json!("Jakarta"))
    );
    assert_eq!(
        upd.after.as_ref().and_then(|m| m.get("city")),
        Some(&json!("Bandung"))
    );

    let del = parse_test_decoding_line(
        "shop",
        "0/16B3800",
        "table public.orders: DELETE: id[integer]:42",
    )
    .expect("parse delete");
    assert_eq!(del.op, CdcOp::Delete);
    assert!(del.after.is_none());
    assert_eq!(
        del.before.as_ref().and_then(|m| m.get("id")),
        Some(&json!(42))
    );
}

#[test]
fn validates_table_filter_and_mysql_value_conversions() {
    let filter = vec!["public.orders".to_string(), "items".to_string()];
    assert!(matches_table_filter(
        Some(&filter),
        Some("public"),
        "orders"
    ));
    assert!(matches_table_filter(Some(&filter), Some("shop"), "items"));
    assert!(!matches_table_filter(
        Some(&filter),
        Some("public"),
        "users"
    ));
    assert!(matches_table_filter(None, Some("public"), "anything"));

    assert_eq!(mysql_value_to_json(&MySqlValue::Int(7)), json!(7));
    assert_eq!(
        mysql_value_to_json(&MySqlValue::String("hi".to_string())),
        json!("hi")
    );
    assert_eq!(
        mysql_value_to_json(&MySqlValue::Date(Date {
            year: 2026,
            month: 12,
            day: 6
        })),
        json!("2026-12-06")
    );
    assert_eq!(
        mysql_value_to_json(&MySqlValue::DateTime(DateTime {
            year: 2026,
            month: 12,
            day: 6,
            hour: 9,
            minute: 30,
            second: 15,
            millis: 250,
        })),
        json!("2026-12-06T09:30:15.250Z")
    );
}

#[test]
fn validates_postgres_and_mysql_cdc_configs() {
    let bad_pg = serde_json::from_value(json!({
        "host": "localhost",
        "database": "db",
        "user": "pg",
        "slot": ""
    }))
    .expect("parse");
    assert!(PostgresCdc::build(bad_pg).is_err());

    let ok_pg = serde_json::from_value(json!({
        "host": "localhost",
        "database": "db",
        "user": "pg",
        "slot": "my_slot"
    }))
    .expect("parse");
    assert!(PostgresCdc::build(ok_pg).is_ok());

    let bad_my = serde_json::from_value(json!({
        "host": "localhost",
        "user": "root",
        "server_id": 0
    }))
    .expect("parse");
    assert!(MysqlCdc::build(bad_my).is_err());

    let ok_my = serde_json::from_value(json!({
        "host": "localhost",
        "user": "root"
    }))
    .expect("parse");
    assert!(MysqlCdc::build(ok_my).is_ok());
}

/// Real PostgreSQL 17 (`wal_level=logical`) Podman testcontainer E2E:
/// verifies Debezium `c`/`u`/`d` envelopes and LSN checkpoint resume.
#[tokio::test]
#[ignore = "requires podman/docker for postgres logical replication testcontainer"]
async fn postgres_logical_cdc_testcontainer_e2e() {
    use sqlx::postgres::PgPoolOptions;
    use testcontainers::core::IntoContainerPort;
    use testcontainers::runners::AsyncRunner;
    use testcontainers::{GenericImage, ImageExt};

    let container = GenericImage::new("docker.io/library/postgres", "17-alpine")
        .with_exposed_port(5432.tcp())
        .with_env_var("POSTGRES_PASSWORD", "testpass")
        .with_env_var("POSTGRES_DB", "cdcdb")
        .with_cmd([
            "postgres",
            "-c",
            "wal_level=logical",
            "-c",
            "max_replication_slots=4",
            "-c",
            "max_wal_senders=4",
        ])
        .start()
        .await
        .expect("start postgres logical container");

    let port = container.get_host_port_ipv4(5432).await.expect("pg port");
    let url = format!("postgres://postgres:testpass@127.0.0.1:{port}/cdcdb");

    // Wait for Postgres to accept SQL connections.
    let mut pool_opt = None;
    for _ in 0..40 {
        if let Ok(p) = PgPoolOptions::new().max_connections(2).connect(&url).await {
            pool_opt = Some(p);
            break;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    let pool = pool_opt.expect("connect to postgres");

    sqlx::query("CREATE TABLE orders (id INT PRIMARY KEY, city TEXT)")
        .execute(&pool)
        .await
        .expect("create table");
    sqlx::query("ALTER TABLE orders REPLICA IDENTITY FULL")
        .execute(&pool)
        .await
        .expect("replica identity full");
    sqlx::query("SELECT pg_create_logical_replication_slot('smeltd_e2e_slot', 'test_decoding')")
        .execute(&pool)
        .await
        .expect("create slot");

    // Perform INSERT -> UPDATE -> DELETE.
    sqlx::query("INSERT INTO orders VALUES (1, 'Jakarta')")
        .execute(&pool)
        .await
        .expect("insert");
    sqlx::query("UPDATE orders SET city = 'Bandung' WHERE id = 1")
        .execute(&pool)
        .await
        .expect("update");
    sqlx::query("DELETE FROM orders WHERE id = 1")
        .execute(&pool)
        .await
        .expect("delete");

    let dir = folder("pg_cdc");
    let make_yaml = |out_file: &str| {
        format!(
            r#"
apiVersion: smeltd/v1
kind: Pipeline
name: pg_cdc_e2e
nodes:
  - id: cdc
    type: postgres_cdc
    host: 127.0.0.1
    port: {port}
    database: cdcdb
    user: postgres
    password: testpass
    slot: smeltd_e2e_slot
    tables: [public.orders]
    checkpoint_key: pg_cdc_cp
  - id: out
    type: json_output
    file: {out_file}
    layout: lines
links:
  - {{ from: cdc, to: out }}
"#
        )
    };

    let reg = Registry::builtin();
    let ctx = RunContext::new()
        .with_process_env(std::iter::empty::<(String, String)>())
        .with_project_dir(&dir)
        .with_definition_dir(&dir);

    let r1 = crate::run_with(
        &reg,
        &reg.load(&make_yaml("batch1.jsonl")).expect("yaml 1"),
        &ctx,
        &CancellationToken::new(),
    )
    .await
    .expect("run 1");
    assert_eq!(r1.status, RunStatus::Succeeded, "{:?}", r1.first_error());

    let lines1: Vec<Value> = std::fs::read_to_string(dir.join("batch1.jsonl"))
        .expect("read batch1")
        .lines()
        .map(|l| serde_json::from_str(l).expect("parse jsonl"))
        .collect();
    assert_eq!(lines1.len(), 3, "{lines1:?}");
    assert_eq!(lines1[0]["op"], "c");
    assert_eq!(lines1[1]["op"], "u");
    assert_eq!(lines1[2]["op"], "d");
    assert!(
        lines1[0]["after"]
            .as_str()
            .unwrap_or("")
            .contains("Jakarta")
    );
    assert!(
        lines1[1]["after"]
            .as_str()
            .unwrap_or("")
            .contains("Bandung")
    );

    let cp = CheckpointStore::for_dir(&dir)
        .load("pg_cdc_cp")
        .expect("load cp")
        .expect("cp present");
    assert!(cp.get_str("lsn").is_some());

    // Insert a 2nd row and re-run: must only receive the new insert (no duplicates).
    sqlx::query("INSERT INTO orders VALUES (2, 'Surabaya')")
        .execute(&pool)
        .await
        .expect("insert 2");
    let r2 = crate::run_with(
        &reg,
        &reg.load(&make_yaml("batch2.jsonl")).expect("yaml 2"),
        &ctx,
        &CancellationToken::new(),
    )
    .await
    .expect("run 2");
    assert_eq!(r2.status, RunStatus::Succeeded, "{:?}", r2.first_error());

    let lines2: Vec<Value> = std::fs::read_to_string(dir.join("batch2.jsonl"))
        .expect("read batch2")
        .lines()
        .map(|l| serde_json::from_str(l).expect("parse jsonl"))
        .collect();
    assert_eq!(lines2.len(), 1, "{lines2:?}");
    assert_eq!(lines2[0]["op"], "c");
    assert!(
        lines2[0]["after"]
            .as_str()
            .unwrap_or("")
            .contains("Surabaya")
    );

    pool.close().await;
    drop(container);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Real MySQL 8.4 (`--log-bin`, `ROW` format) Podman testcontainer E2E:
/// verifies Debezium `c`/`u`/`d` envelopes and binlog `(file, pos)` checkpoint resume.
#[tokio::test]
#[ignore = "requires podman/docker for mysql binlog testcontainer"]
async fn mysql_binlog_cdc_testcontainer_e2e() {
    use sqlx::mysql::MySqlPoolOptions;
    use testcontainers::core::IntoContainerPort;
    use testcontainers::runners::AsyncRunner;
    use testcontainers::{GenericImage, ImageExt};

    let container = GenericImage::new("docker.io/library/mysql", "8.4")
        .with_exposed_port(3306.tcp())
        .with_env_var("MYSQL_ROOT_PASSWORD", "testpass")
        .with_env_var("MYSQL_DATABASE", "cdcdb")
        .with_cmd([
            "--server-id=1",
            "--log-bin=mysql-bin",
            "--binlog-format=ROW",
            "--binlog-row-image=FULL",
            "--binlog-row-metadata=FULL",
        ])
        .start()
        .await
        .expect("start mysql binlog container");

    let port = container
        .get_host_port_ipv4(3306)
        .await
        .expect("mysql port");
    let url = format!("mysql://root:testpass@127.0.0.1:{port}/cdcdb");

    let mut pool_opt = None;
    for _ in 0..80 {
        if let Ok(p) = MySqlPoolOptions::new()
            .max_connections(2)
            .connect(&url)
            .await
        {
            pool_opt = Some(p);
            break;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    let pool = pool_opt.expect("connect to mysql");

    sqlx::query("CREATE TABLE orders (id INT PRIMARY KEY, city VARCHAR(64))")
        .execute(&pool)
        .await
        .expect("create table");
    sqlx::query("INSERT INTO orders VALUES (1, 'Jakarta')")
        .execute(&pool)
        .await
        .expect("insert");
    sqlx::query("UPDATE orders SET city = 'Bandung' WHERE id = 1")
        .execute(&pool)
        .await
        .expect("update");
    sqlx::query("DELETE FROM orders WHERE id = 1")
        .execute(&pool)
        .await
        .expect("delete");

    let dir = folder("mysql_cdc");
    let make_yaml = |out_file: &str, max_recs: usize| {
        format!(
            r#"
apiVersion: smeltd/v1
kind: Pipeline
name: mysql_cdc_e2e
nodes:
  - id: cdc
    type: mysql_cdc
    host: 127.0.0.1
    port: {port}
    user: root
    password: testpass
    server_id: 9001
    tables: [cdcdb.orders]
    max_records: {max_recs}
    checkpoint_key: mysql_cdc_cp
  - id: out
    type: json_output
    file: {out_file}
    layout: lines
links:
  - {{ from: cdc, to: out }}
"#
        )
    };

    let reg = Registry::builtin();
    let ctx = RunContext::new()
        .with_process_env(std::iter::empty::<(String, String)>())
        .with_project_dir(&dir)
        .with_definition_dir(&dir);

    let r1 = crate::run_with(
        &reg,
        &reg.load(&make_yaml("batch1.jsonl", 3)).expect("yaml 1"),
        &ctx,
        &CancellationToken::new(),
    )
    .await
    .expect("run 1");
    assert_eq!(r1.status, RunStatus::Succeeded, "{:?}", r1.first_error());

    let lines1: Vec<Value> = std::fs::read_to_string(dir.join("batch1.jsonl"))
        .expect("read batch1")
        .lines()
        .map(|l| serde_json::from_str(l).expect("parse jsonl"))
        .collect();
    assert_eq!(lines1.len(), 3, "{lines1:?}");
    assert_eq!(lines1[0]["op"], "c");
    assert_eq!(lines1[1]["op"], "u");
    assert_eq!(lines1[2]["op"], "d");

    let cp = CheckpointStore::for_dir(&dir)
        .load("mysql_cdc_cp")
        .expect("load cp")
        .expect("cp saved");
    assert!(cp.get_str("file").is_some());
    assert!(cp.get_u64("pos").is_some());

    // Insert 2nd row and resume from saved (file, pos).
    sqlx::query("INSERT INTO orders VALUES (2, 'Surabaya')")
        .execute(&pool)
        .await
        .expect("insert 2");
    let r2 = crate::run_with(
        &reg,
        &reg.load(&make_yaml("batch2.jsonl", 1)).expect("yaml 2"),
        &ctx,
        &CancellationToken::new(),
    )
    .await
    .expect("run 2");
    assert_eq!(r2.status, RunStatus::Succeeded, "{:?}", r2.first_error());

    let lines2: Vec<Value> = std::fs::read_to_string(dir.join("batch2.jsonl"))
        .expect("read batch2")
        .lines()
        .map(|l| serde_json::from_str(l).expect("parse jsonl"))
        .collect();
    assert_eq!(lines2.len(), 1, "{lines2:?}");
    assert_eq!(lines2[0]["op"], "c");
    assert!(
        lines2[0]["after"]
            .as_str()
            .unwrap_or("")
            .contains("Surabaya")
    );

    pool.close().await;
    drop(container);
    let _ = std::fs::remove_dir_all(&dir);
}
