//! Unit tests for `table_compare`.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{ArrayRef, RecordBatch, StringArray};
use serde_json::json;

use super::{TableCompare, TableCompareConfig};
use crate::nodes::testing::{collect, config};
use crate::nodes::testservers::LiteFile;
use crate::registry::NodeSpec;

/// Config validation catches missing/both table specs, empty keys, and duplicate output names.
#[test]
fn checks_config() {
    for bad in [
        json!({ "reference_connection": "db", "compare_table": "b", "key_fields": ["id"] }),
        json!({ "reference_connection": "db", "reference_table": "a", "reference_table_field": "f", "compare_table": "b", "key_fields": ["id"] }),
        json!({ "reference_connection": "db", "reference_table": "a", "compare_table": "b", "key_fields": [] }),
        json!({ "reference_connection": "db", "reference_table": "a", "compare_table": "b", "key_fields": ["id"],
                "nr_errors_field": "x", "nr_records_different_field": "x" }),
    ] {
        let cfg: TableCompareConfig = config(bad);
        assert!(TableCompare::build(cfg).is_err());
    }
}

/// Compares two SQLite tables in source mode and per-record mode, respecting `exclude_fields`.
#[tokio::test]
async fn compares_tables_on_sqlite() {
    let lite = LiteFile::new(
        "tbl_cmp",
        "t",
        "CREATE TABLE t_ref (id INTEGER PRIMARY KEY, name TEXT, ts TEXT);
         CREATE TABLE t_cmp (id INTEGER PRIMARY KEY, name TEXT, ts TEXT);
         INSERT INTO t_ref VALUES (1, 'a', 't1'), (2, 'b', 't1'), (3, 'c', 't1');
         INSERT INTO t_cmp VALUES (1, 'a', 't2'), (2, 'B', 't2'), (4, 'd', 't2');",
    )
    .await;

    // Source mode, excluding `ts`: id=1 matches, id=2 differs, id=3 left-only, id=4 right-only.
    let node = TableCompare::build(config(json!({
        "reference_connection": lite.server.connection,
        "reference_table": "t_ref",
        "compare_table": "t_cmp",
        "key_fields": ["id"],
        "exclude_fields": ["ts"]
    })))
    .expect("build");

    let out = collect(node, Vec::new()).await.expect("run");
    assert_eq!(out.len(), 1);
    let b = &out[0];
    let v = |i: usize| b.column(i).as_primitive::<Int64Type>().value(0);
    assert_eq!(v(0), 3, "nr_errors");
    assert_eq!(v(1), 3, "nr_ref");
    assert_eq!(v(2), 3, "nr_cmp");
    assert_eq!(v(3), 1, "only_in_ref (id=3)");
    assert_eq!(v(4), 1, "only_in_cmp (id=4)");
    assert_eq!(v(5), 1, "different (id=2)");

    // Transform mode with table names in fields (comparing t_ref against itself => 0 errors).
    let input = RecordBatch::try_from_iter([
        ("r", Arc::new(StringArray::from(vec!["t_ref"])) as ArrayRef),
        ("c", Arc::new(StringArray::from(vec!["t_ref"])) as ArrayRef),
    ])
    .expect("input");
    let node = TableCompare::build(config(json!({
        "reference_connection": lite.server.connection,
        "reference_table_field": "r",
        "compare_table_field": "c",
        "key_fields": ["id"]
    })))
    .expect("build transform");
    let out = collect(node, vec![input]).await.expect("run transform");
    assert_eq!(out[0].column(2).as_primitive::<Int64Type>().value(0), 0);
}
