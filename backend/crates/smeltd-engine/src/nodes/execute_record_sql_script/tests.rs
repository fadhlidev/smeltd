//! Unit tests for `execute_record_sql_script`.

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, StringArray};
use serde_json::json;

use super::{ExecuteRecordSqlScript, ExecuteRecordSqlScriptConfig};
use crate::nodes::testing::config;
use crate::nodes::testservers::{LiteFile, texts};
use crate::pipeline::run_detached_rejecting;
use crate::registry::NodeSpec;

/// Config validation catches missing connection and blank `sql_field`.
#[test]
fn checks_config() {
    for bad in [
        json!({ "sql_field": "q" }),
        json!({ "connection": "shop", "sql_field": "   " }),
    ] {
        let cfg: ExecuteRecordSqlScriptConfig = config(bad);
        assert!(ExecuteRecordSqlScript::build(cfg).is_err());
    }
}

/// Executes inline SQL per record, rejects blank/null SQL, and supports `read_from_file: true`.
#[tokio::test]
async fn executes_inline_and_file_sql_on_sqlite() {
    let lite = LiteFile::new("exec_row_sql", "t", "CREATE TABLE log (msg TEXT)").await;

    let stmts: ArrayRef = Arc::new(StringArray::from(vec![
        Some("INSERT INTO log VALUES ('one'); INSERT INTO log VALUES ('two')"),
        Some("   "),
        None,
        Some("INSERT INTO log VALUES ('three')"),
    ]));
    let batch = RecordBatch::try_from_iter([("stmt", stmts)]).expect("batch");

    let node = ExecuteRecordSqlScript::build(config(json!({
        "connection": lite.server.connection,
        "sql_field": "stmt"
    })))
    .expect("build");

    let done = run_detached_rejecting(node, Some(vec![batch]), Vec::new(), &[])
        .await
        .expect("run");
    assert_eq!(done.records_out, 2);
    assert_eq!(done.records_error, 2);
    let rows = texts(&lite.server, "SELECT msg FROM log ORDER BY rowid").await;
    assert_eq!(rows, vec!["one", "two", "three"]);

    // Execute SQL from files referenced in `sql_field`.
    let dir = tempfile::tempdir().expect("tempdir");
    let f1 = dir.path().join("a.sql");
    std::fs::write(&f1, "INSERT INTO log VALUES ('from_file')").expect("write sql");
    let paths: ArrayRef = Arc::new(StringArray::from(vec![f1.to_string_lossy().as_ref()]));
    let fbatch = RecordBatch::try_from_iter([("sql_path", paths)]).expect("fbatch");

    let node = ExecuteRecordSqlScript::build(config(json!({
        "connection": lite.server.connection,
        "sql_field": "sql_path",
        "read_from_file": true
    })))
    .expect("build file mode");

    let done = run_detached_rejecting(node, Some(vec![fbatch]), Vec::new(), &[])
        .await
        .expect("run file mode");
    assert_eq!(done.records_out, 1);
    assert_eq!(done.records_error, 0);
    let rows = texts(&lite.server, "SELECT msg FROM log ORDER BY rowid").await;
    assert_eq!(rows, vec!["one", "two", "three", "from_file"]);
}
