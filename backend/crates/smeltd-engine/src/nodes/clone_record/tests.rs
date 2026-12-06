//! Unit tests for `clone_record`.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use serde_json::json;

use super::{CloneRecord, CloneRecordConfig};
use crate::nodes::testing::{collect, config};
use crate::pipeline::run_detached_rejecting;
use crate::registry::NodeSpec;

/// Config validation catches missing/both count options, blank names, and colliding flag/num names.
#[test]
fn checks_config() {
    for bad in [
        json!({}),
        json!({ "nr_clones": 1, "nr_clones_field": "c" }),
        json!({ "nr_clones_field": " " }),
        json!({ "nr_clones": 1, "add_clone_flag": true, "clone_flag_field": "" }),
        json!({ "nr_clones": 1, "add_clone_num": true, "clone_num_field": " " }),
        json!({ "nr_clones": 1, "add_clone_flag": true, "clone_flag_field": "x", "add_clone_num": true, "clone_num_field": "x" }),
    ] {
        let cfg: CloneRecordConfig = config(bad);
        assert!(CloneRecord::build(cfg).is_err());
    }
}

/// Clones records with fixed count, flag, and sequence number.
#[tokio::test]
async fn clones_with_fixed_count_and_metadata() {
    let batch =
        RecordBatch::try_from_iter([("id", Arc::new(Int64Array::from(vec![10, 20])) as ArrayRef)])
            .expect("batch");
    let node = CloneRecord::build(config(json!({
        "nr_clones": 2,
        "add_clone_flag": true,
        "add_clone_num": true
    })))
    .expect("build");

    let out = collect(node, vec![batch]).await.expect("run");
    assert_eq!(out.len(), 1);
    assert_eq!(
        out[0].column(0).as_primitive::<Int64Type>().values(),
        &[10, 10, 10, 20, 20, 20]
    );
    let flags: Vec<bool> = out[0]
        .column(1)
        .as_boolean()
        .iter()
        .map(|v| v.expect("b"))
        .collect();
    assert_eq!(flags, vec![false, true, true, false, true, true]);
    assert_eq!(
        out[0].column(2).as_primitive::<Int64Type>().values(),
        &[0, 1, 2, 0, 1, 2]
    );
}

/// Dynamic `nr_clones_field` supports 0, null (treated as 0), and rejects negative counts.
#[tokio::test]
async fn dynamic_clone_field_and_rejects_negative() {
    let batch = RecordBatch::try_from_iter([
        ("id", Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef),
        (
            "n",
            Arc::new(Int64Array::from(vec![Some(1), None, Some(-2)])) as ArrayRef,
        ),
    ])
    .expect("batch");
    let node = CloneRecord::build(config(json!({ "nr_clones_field": "n" }))).expect("build");

    let done = run_detached_rejecting(node, Some(vec![batch]), Vec::new(), &[])
        .await
        .expect("run");
    assert_eq!(done.records_out, 3, "row1 x2 + row2 x1");
    assert_eq!(done.records_error, 1, "negative rejected");
}
