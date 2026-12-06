//! Tests of `call_db_procedure`.

use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use serde_json::json;

use super::*;
use crate::nodes::testing::{collect, config};
use crate::nodes::testservers::LiteFile;

/// Builds a `call_db_procedure` node from JSON.
fn build(v: serde_json::Value) -> Result<Box<dyn Node>, Diagnostic> {
    CallDbProcedure::build(config(v))
}

/// Generates PostgreSQL `SELECT` / `CALL` SQL for scalar return, OUT params, and void CALL.
#[test]
fn builds_postgres_sql() {
    let scalar = check(config(json!({
        "host": "h", "database": "d", "user": "u",
        "schema": "billing", "procedure": "calc_tax",
        "args": [{ "field": "amount" }, { "field": "region" }],
        "result": "tax"
    })))
    .expect("checked");
    let (sql, ins, outs) = exec::pg_sql(&scalar);
    assert_eq!(sql, "SELECT \"billing\".\"calc_tax\"($1, $2) AS \"tax\"");
    assert_eq!(ins.len(), 2);
    assert_eq!(outs, ["tax"]);

    let with_out = check(config(json!({
        "host": "h", "database": "d", "user": "u",
        "procedure": "split_amount",
        "args": [
            { "field": "amount", "direction": "in" },
            { "name": "net", "direction": "out" },
            { "name": "fee", "direction": "out" }
        ]
    })))
    .expect("checked");
    let (sql, ins, outs) = exec::pg_sql(&with_out);
    assert_eq!(sql, "SELECT * FROM \"split_amount\"($1)");
    assert_eq!(ins.len(), 1);
    assert_eq!(outs, ["net", "fee"]);

    let void_call = check(config(json!({
        "host": "h", "database": "d", "user": "u",
        "procedure": "touch_row",
        "args": [{ "field": "id" }]
    })))
    .expect("checked");
    let (sql, ins, outs) = exec::pg_sql(&void_call);
    assert_eq!(sql, "CALL \"touch_row\"($1)");
    assert_eq!(ins.len(), 1);
    assert!(outs.is_empty());
}

/// Generates MySQL `CALL` SQL with session variables for OUT arguments.
#[test]
fn builds_mysql_sql() {
    let c = check(config(json!({
        "host": "h", "database": "d", "user": "u",
        "schema": "app", "procedure": "p",
        "args": [
            { "field": "x", "direction": "in" },
            { "name": "y", "direction": "out" }
        ]
    })))
    .expect("checked");
    let (call, fetch, ins, outs) = exec::mysql_sql(&c);
    assert_eq!(call, "CALL `app`.`p`(?, @_smeltd_out_1)");
    assert_eq!(fetch.as_deref(), Some("SELECT @_smeltd_out_1 AS `y`"));
    assert_eq!(ins.len(), 1);
    assert_eq!(outs, ["y"]);
}

/// Unsupported drivers (such as SQLite) fail with a clear error message.
#[tokio::test]
async fn rejects_unsupported_driver() {
    let lite = LiteFile::new("proc", "unsup", "CREATE TABLE t (id INTEGER)").await;
    let node = build(json!({
        "connection": lite.server.connection,
        "procedure": "my_proc",
    }))
    .expect("build");
    let b = RecordBatch::try_from_iter([("id", Arc::new(Int64Array::from(vec![1])) as ArrayRef)])
        .expect("batch");
    let err = collect(node, vec![b]).await.expect_err("unsupported");
    assert!(err.summary.contains("not supported"), "{err:?}");
}

/// Config validation: blank procedure, missing field/name by direction, duplicate output names, unknown keys.
#[test]
fn checks_config() {
    let c: CallDbProcedureConfig = config(json!({
        "host": "h", "database": "d", "user": "u", "password": "secret",
        "procedure": "p"
    }));
    assert!(!format!("{c:?}").contains("secret"));
    assert!(c.auto_commit);

    for (cfg, at) in [
        (
            json!({ "host": "h", "database": "d", "user": "u", "procedure": " " }),
            KeyPath::root().key("procedure"),
        ),
        (
            json!({ "host": "h", "database": "d", "user": "u", "procedure": "p", "result": " " }),
            KeyPath::root().key("result"),
        ),
        (
            json!({ "host": "h", "database": "d", "user": "u", "procedure": "p",
                    "args": [{ "direction": "in" }] }),
            KeyPath::root().key("args").index(0).key("field"),
        ),
        (
            json!({ "host": "h", "database": "d", "user": "u", "procedure": "p",
                    "args": [{ "direction": "out" }] }),
            KeyPath::root().key("args").index(0).key("name"),
        ),
        (
            json!({ "host": "h", "database": "d", "user": "u", "procedure": "p",
                    "args": [{ "direction": "inout" }] }),
            KeyPath::root().key("args").index(0).key("field"),
        ),
        (
            json!({ "host": "h", "database": "d", "user": "u", "procedure": "p",
                    "result": "x", "args": [{ "direction": "out", "name": "x" }] }),
            KeyPath::root().key("args").index(0).key("name"),
        ),
    ] {
        let e = build(cfg).err().expect("refused");
        assert_eq!(e.location.path, Some(at), "{e:?}");
    }
    assert!(
        serde_json::from_value::<CallDbProcedureConfig>(json!({
            "host": "h", "database": "d", "user": "u", "procedure": "p", "nope": 1
        }))
        .is_err()
    );
}
