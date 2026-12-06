//! Unit tests for `analytic_query`.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use serde_json::json;

use super::{AnalyticQuery, AnalyticQueryConfig};
use crate::nodes::testing::{collect, config};
use crate::registry::NodeSpec;

/// Config validation catches empty queries, duplicate names, blank subjects, and zero offset.
#[test]
fn checks_config() {
    for bad in [
        json!({ "queries": [] }),
        json!({ "queries": [{ "name": "", "subject": "x", "op": "lag" }] }),
        json!({ "queries": [{ "name": "a", "subject": "x", "op": "lag" }, { "name": "a", "subject": "x", "op": "lead" }] }),
        json!({ "queries": [{ "name": "a", "subject": " ", "op": "first" }] }),
        json!({ "queries": [{ "name": "a", "subject": "x", "op": "lag", "offset": 0 }] }),
        json!({ "queries": [{ "name": "a", "subject": "x", "op": "lead", "offset": 0 }] }),
    ] {
        let cfg: AnalyticQueryConfig = config(bad);
        assert!(AnalyticQuery::build(cfg).is_err());
    }
}

/// Computes `lag`, `lead`, `first`, and `last` across partitions and across batch boundaries.
#[tokio::test]
async fn computes_window_functions_across_groups_and_batches() {
    let b1 = RecordBatch::try_from_iter([
        (
            "grp",
            Arc::new(StringArray::from(vec!["A", "A"])) as ArrayRef,
        ),
        ("v", Arc::new(Int64Array::from(vec![10, 20])) as ArrayRef),
    ])
    .expect("b1");
    let b2 = RecordBatch::try_from_iter([
        (
            "grp",
            Arc::new(StringArray::from(vec!["A", "B", "B"])) as ArrayRef,
        ),
        (
            "v",
            Arc::new(Int64Array::from(vec![30, 100, 200])) as ArrayRef,
        ),
    ])
    .expect("b2");

    let node = AnalyticQuery::build(config(json!({
        "group": ["grp"],
        "queries": [
            { "name": "prev", "subject": "v", "op": "lag", "offset": 1 },
            { "name": "next", "subject": "v", "op": "lead", "offset": 1 },
            { "name": "first_v", "subject": "v", "op": "first" },
            { "name": "last_v", "subject": "v", "op": "last" }
        ]
    })))
    .expect("build");

    let out = collect(node, vec![b1, b2]).await.expect("run");
    assert_eq!(out.len(), 2, "one emitted batch per group");

    // Group A: [10, 20, 30]
    let a = &out[0];
    assert_eq!(
        a.column(2)
            .as_primitive::<Int64Type>()
            .iter()
            .collect::<Vec<_>>(),
        vec![None, Some(10), Some(20)]
    );
    assert_eq!(
        a.column(3)
            .as_primitive::<Int64Type>()
            .iter()
            .collect::<Vec<_>>(),
        vec![Some(20), Some(30), None]
    );
    assert_eq!(
        a.column(4)
            .as_primitive::<Int64Type>()
            .iter()
            .collect::<Vec<_>>(),
        vec![Some(10), Some(10), Some(10)]
    );
    assert_eq!(
        a.column(5)
            .as_primitive::<Int64Type>()
            .iter()
            .collect::<Vec<_>>(),
        vec![Some(30), Some(30), Some(30)]
    );

    // Group B: [100, 200]
    let b = &out[1];
    assert_eq!(
        b.column(2)
            .as_primitive::<Int64Type>()
            .iter()
            .collect::<Vec<_>>(),
        vec![None, Some(100)]
    );
    assert_eq!(
        b.column(3)
            .as_primitive::<Int64Type>()
            .iter()
            .collect::<Vec<_>>(),
        vec![Some(200), None]
    );
}
