//! Nodes that turn each record into one record, or send it down the error
//! link: every id that goes in comes out once, in order.

use proptest::prelude::*;
use serde_json::{Value, json};

use super::{batches, config, conserved, in_order, rows, run, sizes};

/// Node type and config of every one-in, one-out node, set up so that the
/// generated records exercise both its output and (where it has one) its
/// error link.
fn one_to_one() -> Vec<(&'static str, Value)> {
    vec![
        (
            "add_a_checksum",
            json!({ "target": "h", "algorithm": "crc32" }),
        ),
        (
            "add_constants",
            json!({ "fields": [{ "name": "c", "value": "crm" }] }),
        ),
        ("add_sequence", json!({ "field": "seq", "end": 7 })),
        (
            "analytic_query",
            json!({
                "group": ["k"],
                "queries": [
                    { "name": "prev_id", "subject": "id", "op": "lag", "offset": 1 },
                    { "name": "next_id", "subject": "id", "op": "lead", "offset": 1 }
                ]
            }),
        ),
        (
            "calculator",
            json!({ "fields": [{ "name": "t", "op": "add", "a": "k", "value": 1 }] }),
        ),
        (
            "concat_fields",
            json!({ "target": "c", "fields": ["s", "k", "s"], "separator": "-" }),
        ),
        (
            "clone_record",
            json!({ "nr_clones": 0, "add_clone_flag": true }),
        ),
        (
            "data_validator",
            json!({ "rules": [{ "field": "k", "null_allowed": false, "min_value": 1 }] }),
        ),
        ("dummy", json!({})),
        (
            "number_range",
            json!({ "field": "k", "target": "r", "default": "high", "ranges": [
                { "upper": 2, "value": "low" },
                { "lower": 2, "upper": 4, "value": "mid" }
            ] }),
        ),
        (
            "formula",
            json!({ "fields": [
                { "name": "twice", "expression": "k * 2" },
                { "name": "n", "expression": "s", "type": "integer" }
            ] }),
        ),
        (
            "get_system_info",
            json!({ "fields": [{ "name": "cpus", "info": "cpu_count" }] }),
        ),
        (
            "get_variables",
            json!({ "fields": [{ "name": "run", "variable": "run.id" }] }),
        ),
        (
            "if_null",
            json!({ "fields": [{ "field": "s", "value": "none" }] }),
        ),
        ("json_output", json!({ "output_field": "doc" })),
        (
            "null_if",
            json!({ "fields": [{ "field": "s", "value": "x" }] }),
        ),
        (
            "replace_in_string",
            json!({ "fields": [{ "field": "s", "out": "t",
                "rules": [{ "search": "a", "with": "b" }] }] }),
        ),
        (
            "regex_evaluation",
            json!({ "field": "s", "pattern": "(-?\\d+)", "captures": [{ "name": "num", "type": "integer" }] }),
        ),
        (
            "javascript",
            json!({
                "script": "function process(r) { return { doubled: r.id * 2 }; }",
                "fields": [{ "name": "doubled", "type": "integer" }]
            }),
        ),
        (
            "python_executor",
            json!({
                "script": "def process(r):\n    return {'doubled': r['id'] * 2}\n",
                "fields": [{ "name": "doubled", "type": "integer" }]
            }),
        ),
        (
            "select_values",
            json!({ "fields": [{ "name": "id" }, { "name": "s", "type": "integer" }],
                "keep_rest": true }),
        ),
        (
            "split_fields",
            json!({ "field": "s", "separator": " ", "keep": true,
                "into": [{ "name": "p1", "type": "integer" }, { "name": "p2" }] }),
        ),
        (
            "string_operations",
            json!({ "fields": [{ "field": "s", "trim": "both", "case": "upper" }] }),
        ),
        ("to_result", json!({})),
        (
            "value_mapper",
            json!({ "field": "s", "out": "m", "map": [{ "from": "x", "to": "y" }],
                "default": "other", "null_to": "none" }),
        ),
        ("write_to_log", json!({ "level": "debug" })),
    ]
}

proptest! {
    #![proptest_config(config())]

    /// Every one-in, one-out node accounts for each record once (sent or
    /// rejected) and keeps the order of what it sends and rejects.
    #[test]
    fn one_to_one_nodes_keep_every_record(rows in rows(), sizes in sizes()) {
        let input = batches(&rows, &sizes);
        for (ty, cfg) in one_to_one() {
            let d = run(ty, cfg, Some(&input), Vec::new(), &[])?;
            conserved(ty, &d, &input, 0)?;
            in_order(ty, &d.batches)?;
            in_order(ty, &d.rejected)?;
        }
    }
}
