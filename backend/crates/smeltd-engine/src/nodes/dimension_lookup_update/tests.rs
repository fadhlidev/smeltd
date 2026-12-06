//! Unit tests for `dimension_lookup_update`.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use serde_json::json;

use super::{DimensionLookupUpdate, DimensionLookupUpdateConfig};
use crate::nodes::testing::{collect, config};
use crate::nodes::testservers::{LiteFile, texts};
use crate::pipeline::run_detached_rejecting;
use crate::registry::NodeSpec;

/// Config validation catches missing connection, empty keys, bad year range, and duplicate columns.
#[test]
fn checks_config() {
    for bad in [
        json!({ "table": "d", "keys": [{ "name": "k" }], "technical_key": "tk" }),
        json!({ "connection": "dwh", "table": "d", "keys": [], "technical_key": "tk" }),
        json!({ "connection": "dwh", "table": "d", "keys": [{ "name": "k" }], "technical_key": " " }),
        json!({ "connection": "dwh", "table": "d", "keys": [{ "name": "k" }], "technical_key": "tk", "min_year": 2020, "max_year": 2020 }),
        json!({ "connection": "dwh", "table": "d", "keys": [{ "name": "k" }], "technical_key": "tk",
                "fields": [{ "name": "a" }, { "name": "b", "column": "a" }] }),
    ] {
        let cfg: DimensionLookupUpdateConfig = config(bad);
        assert!(DimensionLookupUpdate::build(cfg).is_err());
    }
}

/// Exercises SCD Type 2 (`insert`), SCD Type 1 (`update` & `punch_through`), point-in-time lookup, and `null_key`.
#[tokio::test]
async fn maintains_scd1_and_scd2_on_sqlite() {
    let lite = LiteFile::new(
        "dim_dw",
        "t",
        "CREATE TABLE dim_cust (
            cust_key INTEGER PRIMARY KEY,
            version INTEGER NOT NULL,
            date_from TEXT NOT NULL,
            date_to TEXT NOT NULL,
            cid INTEGER NOT NULL,
            city TEXT,
            email TEXT,
            country TEXT
        )",
    )
    .await;

    // 1) Initial insert (v1), 2) unchanged (no-op), 3) SCD2 city change (v2),
    // 4) SCD1 email update (in place on v2), 5) punch_through country (updates v1 & v2),
    // 6) null key rejected.
    let batch = RecordBatch::try_from_iter([
        (
            "cid",
            Arc::new(Int64Array::from(vec![
                Some(10),
                Some(10),
                Some(10),
                Some(10),
                Some(10),
                None,
            ])) as ArrayRef,
        ),
        (
            "city",
            Arc::new(StringArray::from(vec![
                "NYC", "NYC", "LA", "LA", "LA", "SF",
            ])) as ArrayRef,
        ),
        (
            "email",
            Arc::new(StringArray::from(vec![
                "a@x", "a@x", "a@x", "b@x", "b@x", "c@x",
            ])) as ArrayRef,
        ),
        (
            "country",
            Arc::new(StringArray::from(vec!["US", "US", "US", "US", "USA", "US"])) as ArrayRef,
        ),
        (
            "as_of",
            Arc::new(StringArray::from(vec![
                "2025-01-01 00:00:00",
                "2025-02-01 00:00:00",
                "2025-06-01 00:00:00",
                "2025-07-01 00:00:00",
                "2025-08-01 00:00:00",
                "2025-09-01 00:00:00",
            ])) as ArrayRef,
        ),
    ])
    .expect("batch");

    let node = DimensionLookupUpdate::build(config(json!({
        "connection": lite.server.connection,
        "table": "dim_cust",
        "keys": [{ "name": "cid" }],
        "technical_key": "cust_key",
        "stream_date_field": "as_of",
        "fields": [
            { "name": "city", "update": "insert" },
            { "name": "email", "update": "update" },
            { "name": "country", "update": "punch_through" }
        ]
    })))
    .expect("build");

    let done = run_detached_rejecting(node, Some(vec![batch]), Vec::new(), &[])
        .await
        .expect("run");
    assert_eq!(done.records_out, 5);
    assert_eq!(done.records_error, 1);

    let tks: Vec<Option<i64>> = done.batches[0]
        .column(5)
        .as_primitive::<Int64Type>()
        .iter()
        .collect();
    assert_eq!(tks, vec![Some(1), Some(1), Some(2), Some(2), Some(2)]);

    let rows = texts(
        &lite.server,
        "SELECT CAST(cust_key AS TEXT) || ':' || CAST(version AS TEXT) || ':' || city || ':' || email || ':' || country || ':' || date_from || ':' || date_to FROM dim_cust ORDER BY version",
    )
    .await;
    assert_eq!(
        rows,
        vec![
            "1:1:NYC:a@x:USA:1900-01-01 00:00:00:2025-06-01 00:00:00",
            "2:2:LA:b@x:USA:2025-06-01 00:00:00:2199-12-31 23:59:59",
        ]
    );

    // Point-in-time lookup (`update: false`) finds v1 in March and v2 in July.
    let probe = RecordBatch::try_from_iter([
        (
            "cid",
            Arc::new(Int64Array::from(vec![10, 10, 99])) as ArrayRef,
        ),
        (
            "as_of",
            Arc::new(StringArray::from(vec![
                "2025-03-01 00:00:00",
                "2025-07-01 00:00:00",
                "2025-07-01 00:00:00",
            ])) as ArrayRef,
        ),
    ])
    .expect("probe");
    let ro = DimensionLookupUpdate::build(config(json!({
        "connection": lite.server.connection,
        "table": "dim_cust",
        "keys": [{ "name": "cid" }],
        "technical_key": "cust_key",
        "stream_date_field": "as_of",
        "update": false
    })))
    .expect("build ro");
    let out = collect(ro, vec![probe]).await.expect("run ro");
    let found: Vec<Option<i64>> = out[0]
        .column(2)
        .as_primitive::<Int64Type>()
        .iter()
        .collect();
    assert_eq!(found, vec![Some(1), Some(2), None]);
}
