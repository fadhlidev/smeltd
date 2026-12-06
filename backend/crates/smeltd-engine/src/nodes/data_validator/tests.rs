//! Unit tests for `data_validator`.

use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use serde_json::json;

use super::{DataValidator, DataValidatorConfig};
use crate::nodes::testing::config;
use crate::pipeline::run_detached_rejecting;
use crate::registry::NodeSpec;

/// Config validation catches empty rules, contradictory null flags, bad bounds, and invalid regex.
#[test]
fn checks_config() {
    for bad in [
        json!({ "rules": [] }),
        json!({ "rules": [{ "field": "" }] }),
        json!({ "rules": [{ "field": "a", "null_allowed": false, "only_null_allowed": true }] }),
        json!({ "rules": [{ "field": "a", "min_length": 5, "max_length": 2 }] }),
        json!({ "rules": [{ "field": "a", "min_value": 10.0, "max_value": 5.0 }] }),
        json!({ "rules": [{ "field": "a", "regex_expected": "[bad" }] }),
        json!({ "rules": [{ "field": "a", "regex_not_allowed": "(bad" }] }),
    ] {
        let cfg: DataValidatorConfig = config(bad);
        assert!(DataValidator::build(cfg).is_err());
    }
}

/// Passes valid records and routes failing records to error link with `report_all_errors`.
#[tokio::test]
async fn validates_rules_and_rejects_failures() {
    let id: ArrayRef = Arc::new(Int64Array::from(vec![Some(10), Some(0), None, Some(20)]));
    let code: ArrayRef = Arc::new(StringArray::from(vec![
        Some("ORD-123"),
        Some("BAD-1"),
        Some("ORD-999"),
        Some("ORD-abc"),
    ]));
    let batch = RecordBatch::try_from_iter([("id", id), ("code", code)]).expect("batch");

    let node = DataValidator::build(config(json!({
        "report_all_errors": true,
        "rules": [
            { "name": "id_range", "field": "id", "null_allowed": false, "min_value": 1, "max_value": 100 },
            { "name": "code_fmt", "field": "code", "start_string": "ORD-", "regex_expected": "^ORD-\\d+$" }
        ]
    })))
    .expect("build");

    let done = run_detached_rejecting(node, Some(vec![batch]), Vec::new(), &[])
        .await
        .expect("run");
    assert_eq!(done.records_out, 1);
    assert_eq!(done.records_error, 3);
}
