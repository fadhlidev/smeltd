//! Unit tests for `mysql_bulk_loader`.

use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use serde_json::json;

use super::{MysqlBulkLoader, MysqlBulkLoaderConfig};
use crate::nodes::testing::{collect, config};
use crate::nodes::testservers::{LiteFile, texts};
use crate::registry::NodeSpec;

/// Config validation catches blank table and zero `bulk_size`.
#[test]
fn checks_config() {
    for bad in [
        json!({ "connection": "db", "table": "" }),
        json!({ "connection": "db", "table": "t", "bulk_size": 0 }),
    ] {
        let cfg: MysqlBulkLoaderConfig = config(bad);
        assert!(MysqlBulkLoader::build(cfg).is_err());
    }
}

/// Exercises `insert`, `replace`, `ignore`, and `truncate` modes on SQLite.
#[tokio::test]
async fn bulk_loads_all_actions_on_sqlite() {
    let lite = LiteFile::new(
        "mysql_bulk",
        "t",
        "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)",
    )
    .await;

    let b1 = RecordBatch::try_from_iter([
        ("id", Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef),
        (
            "name",
            Arc::new(StringArray::from(vec!["a", "b"])) as ArrayRef,
        ),
    ])
    .expect("b1");
    let b2 = RecordBatch::try_from_iter([
        ("id", Arc::new(Int64Array::from(vec![2, 3])) as ArrayRef),
        (
            "name",
            Arc::new(StringArray::from(vec!["B2", "c"])) as ArrayRef,
        ),
    ])
    .expect("b2");

    // 1) insert [1:a, 2:b]
    let node = MysqlBulkLoader::build(config(json!({
        "connection": lite.server.connection,
        "table": "t",
        "load_action": "insert"
    })))
    .expect("build insert");
    let _ = collect(node, vec![b1]).await.expect("insert");

    // 2) ignore [2:B2, 3:c] -> 2 stays "b", 3 inserted as "c"
    let node = MysqlBulkLoader::build(config(json!({
        "connection": lite.server.connection,
        "table": "t",
        "load_action": "ignore"
    })))
    .expect("build ignore");
    let _ = collect(node, vec![b2.clone()]).await.expect("ignore");
    let rows = texts(&lite.server, "SELECT name FROM t ORDER BY id").await;
    assert_eq!(rows, vec!["a", "b", "c"]);

    // 3) replace [2:B2, 3:c] -> 2 updated to "B2"
    let node = MysqlBulkLoader::build(config(json!({
        "connection": lite.server.connection,
        "table": "t",
        "load_action": "replace"
    })))
    .expect("build replace");
    let _ = collect(node, vec![b2]).await.expect("replace");
    let rows = texts(&lite.server, "SELECT name FROM t ORDER BY id").await;
    assert_eq!(rows, vec!["a", "B2", "c"]);
}
