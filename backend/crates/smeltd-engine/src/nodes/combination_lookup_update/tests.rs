//! Unit tests for `combination_lookup_update`.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{ArrayRef, RecordBatch, StringArray};
use serde_json::json;

use super::{CombinationLookupUpdate, CombinationLookupUpdateConfig};
use crate::nodes::testing::{collect, config};
use crate::nodes::testservers::{LiteFile, texts};
use crate::registry::NodeSpec;

/// Config validation catches missing connection, empty keys, and blank technical_key.
#[test]
fn checks_config() {
    for bad in [
        json!({ "table": "d", "keys": [{ "name": "a" }], "technical_key": "k" }),
        json!({ "connection": "dwh", "table": "", "keys": [{ "name": "a" }], "technical_key": "k" }),
        json!({ "connection": "dwh", "table": "d", "keys": [], "technical_key": "k" }),
        json!({ "connection": "dwh", "table": "d", "keys": [{ "name": "a" }], "technical_key": " " }),
    ] {
        let cfg: CombinationLookupUpdateConfig = config(bad);
        assert!(CombinationLookupUpdate::build(cfg).is_err());
    }
}

/// Inserts missing combinations, reuses existing keys (including NULLs), supports hash/replace/lookup-only.
#[tokio::test]
async fn maintains_junk_dimension_on_sqlite() {
    let lite = LiteFile::new(
        "combo_dw",
        "t",
        "CREATE TABLE dim_flags (flag_key INTEGER PRIMARY KEY, a TEXT, b TEXT, h INTEGER, updated_at TEXT)",
    )
    .await;

    let batch = RecordBatch::try_from_iter([
        (
            "a",
            Arc::new(StringArray::from(vec![
                Some("Y"),
                Some("N"),
                Some("Y"),
                None,
            ])) as ArrayRef,
        ),
        (
            "b",
            Arc::new(StringArray::from(vec![
                Some("web"),
                Some("app"),
                Some("web"),
                Some("web"),
            ])) as ArrayRef,
        ),
    ])
    .expect("batch");

    let node = CombinationLookupUpdate::build(config(json!({
        "connection": lite.server.connection,
        "table": "dim_flags",
        "keys": [{ "name": "a" }, { "name": "b" }],
        "technical_key": "flag_key",
        "hash_field": "h",
        "last_update_field": "updated_at",
        "replace_fields": true
    })))
    .expect("build");

    let out = collect(node, vec![batch]).await.expect("run");
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].num_columns(), 1, "replace_fields drops key columns");
    let keys: Vec<Option<i64>> = out[0]
        .column(0)
        .as_primitive::<Int64Type>()
        .iter()
        .collect();
    assert_eq!(keys, vec![Some(1), Some(2), Some(1), Some(3)]);

    let cnt = texts(&lite.server, "SELECT CAST(COUNT(*) AS TEXT) FROM dim_flags").await;
    assert_eq!(cnt, vec!["3"]);

    // Lookup-only mode (`update: false`) finds existing and returns NULL for unseen.
    let probe = RecordBatch::try_from_iter([
        (
            "a",
            Arc::new(StringArray::from(vec![Some("Y"), Some("Z")])) as ArrayRef,
        ),
        (
            "b",
            Arc::new(StringArray::from(vec![Some("web"), Some("web")])) as ArrayRef,
        ),
    ])
    .expect("probe");
    let ro = CombinationLookupUpdate::build(config(json!({
        "connection": lite.server.connection,
        "table": "dim_flags",
        "keys": [{ "name": "a" }, { "name": "b" }],
        "technical_key": "flag_key",
        "update": false
    })))
    .expect("build ro");
    let out = collect(ro, vec![probe]).await.expect("run ro");
    let found: Vec<Option<i64>> = out[0]
        .column(2)
        .as_primitive::<Int64Type>()
        .iter()
        .collect();
    assert_eq!(found, vec![Some(1), None]);
}
