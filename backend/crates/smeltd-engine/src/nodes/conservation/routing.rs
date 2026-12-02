//! Nodes that route, drop on purpose, reorder or fold records: what they
//! send plus what they reject or fold still adds up to what came in.

use std::collections::BTreeSet;

use proptest::prelude::*;
use serde_json::json;

use super::{
    TEXTS, batches, batches_from, block_on, column, config, conserved, count, ids, in_order, node,
    rows, run, scratch, sizes, sorted,
};
use crate::pipeline::run_detached_rejecting;

proptest! {
    #![proptest_config(config())]

    /// `filter_records` and `switch` send each record to exactly one port.
    #[test]
    fn routers_send_each_record_once(rows in rows(), sizes in sizes()) {
        let input = batches(&rows, &sizes);
        let cond = json!({ "condition": { "field": "k", "op": "ge", "value": 2 } });
        let d = run("filter_records", cond, Some(&input), Vec::new(), &["true", "false"])?;
        conserved("filter_records", &d, &input, 0)?;
        let cases = json!({ "field": "k", "cases": [
            { "port": "low", "values": [0, 1] }, { "port": "mid", "values": [2, 1] }
        ] });
        let d = run("switch", cases, Some(&input), Vec::new(), &["low", "mid", "default"])?;
        conserved("switch", &d, &input, 0)?;
    }

    /// `append_streams` sends every head record, then every tail record,
    /// each once.
    #[test]
    fn append_streams_keeps_both_inputs(head in rows(), tail in rows(), sizes in sizes()) {
        let h = batches(&head, &sizes);
        let t = batches_from(&tail, &sizes, 1_000);
        let d = run("append_streams", json!({}), None, vec![("head", h.clone()), ("tail", t.clone())], &[])?;
        let mut want = ids(&h);
        want.extend(ids(&t));
        prop_assert_eq!(ids(&d.batches), want);
        prop_assert_eq!(d.records_in, count(&h) + count(&t));
        prop_assert_eq!(d.records_out, count(&d.batches));
    }

    /// `abort_pipeline` passes every record on up to its threshold and fails
    /// past it; it never drops a record and goes on.
    #[test]
    fn abort_pipeline_passes_all_or_fails(rows in rows(), sizes in sizes(), threshold in 0_u64..150) {
        let input = batches(&rows, &sizes);
        let cfg = json!({ "threshold": threshold });
        let ran = block_on(run_detached_rejecting(node("abort_pipeline", cfg), Some(input.clone()), Vec::new(), &[]));
        if count(&input) > threshold {
            prop_assert!(ran.is_err(), "more than {} records must fail", threshold);
        } else {
            let d = ran.map_err(|e| TestCaseError::fail(e.to_string()))?;
            conserved("abort_pipeline", &d, &input, 0)?;
        }
    }

    /// Unique rows send one record per key and reject the repeats, so kept
    /// plus rejected is everything; the sorted variant also counts how many
    /// records each kept one stands for.
    #[test]
    fn unique_rows_keep_or_reject_each_record(rows in rows(), sizes in sizes()) {
        let input = batches(&rows, &sizes);
        let cfg = json!({ "fields": ["k"], "reject_duplicates": true });
        let d = run("unique_rows_hash", cfg, Some(&input), Vec::new(), &[])?;
        conserved("unique_rows_hash", &d, &input, 0)?;
        in_order("unique_rows_hash", &d.batches)?;
        let keys: BTreeSet<_> = rows.iter().map(|r| r.0).collect();
        prop_assert_eq!(d.records_out, u64::try_from(keys.len()).expect("fits"));

        let input = batches(&sorted(rows), &sizes);
        let cfg = json!({ "fields": ["k"], "reject_duplicates": true, "count_field": "n" });
        let d = run("unique_rows_sorted", cfg, Some(&input), Vec::new(), &[])?;
        conserved("unique_rows_sorted", &d, &input, 0)?;
        let stands_for: i64 = column(&d.batches, "n").into_iter().map(|n| n.expect("count")).sum();
        prop_assert_eq!(u64::try_from(stands_for).expect("positive"), count(&input));
    }

    /// `sort` sends the same records, ordered by key with nulls last.
    #[test]
    fn sort_reorders_without_loss(rows in rows(), sizes in sizes()) {
        let input = batches(&rows, &sizes);
        let d = run("sort", json!({ "fields": [{ "name": "k" }] }), Some(&input), Vec::new(), &[])?;
        conserved("sort", &d, &input, 0)?;
        let keys = column(&d.batches, "k");
        prop_assert!(keys.is_sorted_by_key(|k| (k.is_none(), *k)), "order {:?}", keys);
    }

    /// `blocking` and `wait_for_nodes` send every record once, in arrival
    /// order; `blocking` with `last_only` sends only the last one.
    #[test]
    fn holders_keep_order(rows in rows(), sizes in sizes()) {
        let input = batches(&rows, &sizes);
        let d = run("blocking", json!({}), Some(&input), Vec::new(), &[])?;
        conserved("blocking", &d, &input, 0)?;
        in_order("blocking", &d.batches)?;
        let d = run("wait_for_nodes", json!({ "nodes": ["a"] }), Some(&input), Vec::new(), &[])?;
        conserved("wait_for_nodes", &d, &input, 0)?;
        in_order("wait_for_nodes", &d.batches)?;
        let d = run("blocking", json!({ "last_only": true }), Some(&input), Vec::new(), &[])?;
        prop_assert_eq!(ids(&d.batches), ids(&input).last().copied().into_iter().collect::<Vec<_>>());
    }

    /// `detect_empty_stream` sends nothing when any record came, else one
    /// all-null record with the input's fields.
    #[test]
    fn empty_stream_is_detected(rows in rows(), sizes in sizes()) {
        let input = batches(&rows, &sizes);
        let ty = "detect_empty_stream";
        let d = run(ty, json!({}), Some(&input), Vec::new(), &[])?;
        if rows.is_empty() {
            prop_assert_eq!(d.batches.iter().map(|b| b.num_rows()).sum::<usize>(), 1);
            let b = &d.batches[0];
            prop_assert!(b.columns().iter().all(|c| c.null_count() == 1));
        } else {
            prop_assert!(d.batches.is_empty());
        }
    }

    /// `identify_last_record_in_a_stream` sends every record once, in
    /// order, flagging exactly the last one.
    #[test]
    fn last_record_is_flagged(rows in rows(), sizes in sizes()) {
        let input = batches(&rows, &sizes);
        let ty = "identify_last_record_in_a_stream";
        let d = run(ty, json!({ "field": "last" }), Some(&input), Vec::new(), &[])?;
        conserved(ty, &d, &input, 0)?;
        in_order(ty, &d.batches)?;
        let flags: Vec<Option<i64>> = column(&d.batches, "last");
        let n = flags.len();
        let want: Vec<Option<i64>> = (0..n).map(|i| Some(i64::from(i + 1 == n))).collect();
        prop_assert_eq!(flags, want);
    }

    /// Both group-bys fold every record into exactly one group: one record
    /// per distinct key, and the row counts add up to the input.
    #[test]
    fn group_by_folds_every_record(rows in rows(), sizes in sizes()) {
        let keys: BTreeSet<_> = rows.iter().map(|r| r.0).collect();
        let cfg = json!({ "group": ["k"], "aggregates": [{ "name": "n", "op": "count_rows" }] });
        let input = batches(&sorted(rows), &sizes);
        for ty in ["group_by", "memory_group_by"] {
            let d = run(ty, cfg.clone(), Some(&input), Vec::new(), &[])?;
            prop_assert_eq!(d.records_in, count(&input), "{}", ty);
            prop_assert_eq!(d.records_out, u64::try_from(keys.len()).expect("fits"), "{}", ty);
            let folded: i64 = column(&d.batches, "n").into_iter().map(|n| n.expect("count")).sum();
            prop_assert_eq!(u64::try_from(folded).expect("positive"), count(&input), "{}", ty);
        }
    }

    /// `record_denormaliser` (both modes) folds every record into exactly
    /// one group, and each record with a key feeds exactly one target:
    /// the per-key counts add up to the records with a key.
    #[test]
    fn record_denormaliser_folds_every_record(rows in rows(), sizes in sizes()) {
        let keys: BTreeSet<_> = rows.iter().map(|r| r.0).collect();
        let keyed = rows.iter().filter(|r| r.1.is_some()).count();
        let names: Vec<String> = (0..TEXTS.len()).map(|i| format!("t{i}")).collect();
        let targets: Vec<_> = TEXTS.iter().zip(&names).map(|(t, n)| {
            json!({ "name": n, "key_value": t, "value_field": "id", "aggregate": "count" })
        }).collect();
        let input = batches(&sorted(rows), &sizes);
        for sorted_input in [true, false] {
            let cfg = json!({ "group": ["k"], "key_field": "s", "targets": targets, "sorted": sorted_input });
            let d = run("record_denormaliser", cfg, Some(&input), Vec::new(), &[])?;
            prop_assert_eq!(d.records_in, count(&input));
            prop_assert_eq!(d.records_out, u64::try_from(keys.len()).expect("fits"));
            let fed: i64 = names.iter()
                .flat_map(|n| column(&d.batches, n))
                .map(|c| c.expect("count"))
                .sum();
            prop_assert_eq!(usize::try_from(fed).expect("positive"), keyed);
        }
    }

    /// `record_normaliser` makes one record per group and incoming record
    /// (less the empty groups with `skip_empty`), each carrying its
    /// record's id, and every source value turns up exactly once.
    #[test]
    fn record_normaliser_splits_every_record(rows in rows(), sizes in sizes()) {
        let input = batches(&rows, &sizes);
        for skip_empty in [false, true] {
            let cfg = json!({ "type_field": "g", "skip_empty": skip_empty, "groups": [
                { "value": "k", "fields": [{ "source": "k", "target": "key" }] },
                { "value": "s", "fields": [{ "source": "s", "target": "text" }] },
            ] });
            let d = run("record_normaliser", cfg, Some(&input), Vec::new(), &[])?;
            let mut want = Vec::new();
            for (id, (k, s)) in ids(&input).into_iter().zip(&rows) {
                for filled in [k.is_some(), s.is_some()] {
                    if filled || !skip_empty {
                        want.push(id);
                    }
                }
            }
            prop_assert_eq!(d.records_in, count(&input));
            prop_assert_eq!(d.records_out, u64::try_from(want.len()).expect("fits"));
            prop_assert_eq!(ids(&d.batches), want);
            let keys: Vec<i64> = column(&d.batches, "key").into_iter().flatten().collect();
            let want_keys: Vec<i64> = rows.iter().filter_map(|r| r.0).collect();
            prop_assert_eq!(keys, want_keys);
        }
    }

    /// `split_field_to_records` makes one record per part of each record,
    /// and at least one per record (a null field or one with only empty
    /// parts under `skip_empty` gives one), each carrying its record's id.
    #[test]
    fn split_field_to_records_keeps_every_record(rows in rows(), sizes in sizes()) {
        let input = batches(&rows, &sizes);
        for skip_empty in [false, true] {
            let cfg = json!({ "field": "s", "separator": " ", "target": "p", "skip_empty": skip_empty });
            let d = run("split_field_to_records", cfg, Some(&input), Vec::new(), &[])?;
            let mut want = Vec::new();
            for (id, (_, s)) in ids(&input).into_iter().zip(&rows) {
                let parts = s.map_or(1, |s| {
                    s.split(' ').filter(|p| !skip_empty || !p.is_empty()).count().max(1)
                });
                want.extend(std::iter::repeat_n(id, parts));
            }
            prop_assert_eq!(d.records_in, count(&input));
            prop_assert_eq!(d.records_out, u64::try_from(want.len()).expect("fits"));
            prop_assert_eq!(ids(&d.batches), want);
        }
    }

    /// `set_variables` passes its one record on, and refuses more than one
    /// rather than pick one.
    #[test]
    fn set_variables_passes_one_or_fails(rows in prop::collection::vec((prop::option::of(0_i64..5), Just(Some("v"))), 0..3), sizes in sizes()) {
        let input = batches(&rows, &sizes);
        let cfg = json!({ "variables": [{ "field": "s", "variable": "LAST" }] });
        let ran = block_on(run_detached_rejecting(node("set_variables", cfg), Some(input.clone()), Vec::new(), &[]));
        if rows.len() > 1 {
            prop_assert!(ran.is_err(), "{} records must fail", rows.len());
        } else {
            let d = ran.map_err(|e| TestCaseError::fail(e.to_string()))?;
            conserved("set_variables", &d, &input, 0)?;
        }
    }

    /// `sub_pipeline` hands every record through a child of input, `dummy`
    /// and output, in order; on their own the output node passes every
    /// record on and the input node sends none.
    #[test]
    fn sub_pipeline_keeps_each_record(rows in rows(), sizes in sizes()) {
        let input = batches(&rows, &sizes);
        let dir = scratch("sub");
        let child = dir.join("child.pipeline.yaml");
        std::fs::write(&child, "apiVersion: smeltd/v1\nkind: Pipeline\nname: c\nnodes:\n  - { id: i, type: sub_pipeline_input }\n  - { id: d, type: dummy }\n  - { id: o, type: sub_pipeline_output }\nlinks: [{ from: i, to: d }, { from: d, to: o }]\n").expect("child");
        let cfg = json!({ "pipeline": child.to_string_lossy() });
        let d = run("sub_pipeline", cfg, Some(&input), Vec::new(), &[])?;
        conserved("sub_pipeline", &d, &input, 0)?;
        in_order("sub_pipeline", &d.batches)?;
        let d = run("sub_pipeline_output", json!({}), Some(&input), Vec::new(), &[])?;
        conserved("sub_pipeline_output", &d, &input, 0)?;
        let d = run("sub_pipeline_input", json!({}), None, Vec::new(), &[])?;
        prop_assert_eq!(count(&d.batches), 0);
    }

    /// `sub_pipeline_simple` hands every record through the same kind of
    /// child, in order, with `id` renamed on the way in and back again.
    #[test]
    fn sub_pipeline_simple_keeps_each_record(rows in rows(), sizes in sizes()) {
        let input = batches(&rows, &sizes);
        let dir = scratch("sub-simple");
        let child = dir.join("child.pipeline.yaml");
        std::fs::write(&child, "apiVersion: smeltd/v1\nkind: Pipeline\nname: c\nnodes:\n  - { id: i, type: sub_pipeline_input, fields: [{ name: key, type: integer }] }\n  - { id: d, type: dummy }\n  - { id: o, type: sub_pipeline_output }\nlinks: [{ from: i, to: d }, { from: d, to: o }]\n").expect("child");
        let cfg = json!({
            "pipeline": child.to_string_lossy(),
            "inputs": [{ "field": "id", "as": "key" }],
            "outputs": [{ "field": "key", "as": "id" }],
        });
        let d = run("sub_pipeline_simple", cfg, Some(&input), Vec::new(), &[])?;
        conserved("sub_pipeline_simple", &d, &input, 0)?;
        in_order("sub_pipeline_simple", &d.batches)?;
    }

    /// `template_injection` reads every record as metadata and sends none
    /// of them on: only what the template hands back comes out, and nothing
    /// is rejected.
    #[test]
    fn template_injection_reads_every_record(rows in rows(), sizes in sizes()) {
        let input = batches(&rows, &sizes);
        let dir = scratch("inject");
        let t = dir.join("t.pipeline.yaml");
        std::fs::write(&t, "apiVersion: smeltd/v1\nkind: Pipeline\nname: t\nnodes:\n  - { id: g, type: generate_records, limit: 1, fields: [{ name: x, value: a }] }\n  - { id: o, type: sub_pipeline_output }\nlinks: [{ from: g, to: o }]\n").expect("template");
        let cfg = json!({ "template": t.to_string_lossy(), "inject": [{ "node": "g", "key": "limit", "list": "id" }] });
        let d = run("template_injection", cfg, Some(&input), Vec::new(), &[]);
        let n = count(&input);
        if n == 0 {
            let d = d?;
            prop_assert_eq!(d.records_in, 0);
            prop_assert_eq!(count(&d.batches), 1);
        } else {
            // A list is not a valid limit: the template is refused after
            // every record was read.
            prop_assert!(d.is_err());
        }
        let cfg = json!({ "template": t.to_string_lossy() });
        let d = run("template_injection", cfg, Some(&input), Vec::new(), &[])?;
        prop_assert_eq!(d.records_in, n);
        prop_assert_eq!(d.records_error, 0);
        prop_assert_eq!(count(&d.batches), 1);
    }

    /// `pipeline_executor` and `workflow_executor` hand every record
    /// through a child that gives it back, once and in order, whatever the
    /// group size.
    #[test]
    fn executors_keep_each_record(rows in rows(), sizes in sizes(), group in 1_usize..5) {
        let input = batches(&rows, &sizes);
        let dir = scratch("exec");
        std::fs::write(dir.join("c.pipeline.yaml"), "apiVersion: smeltd/v1\nkind: Pipeline\nname: c\nnodes:\n  - { id: r, type: from_result }\n  - { id: o, type: to_result }\nlinks: [{ from: r, to: o }]\n").expect("child");
        std::fs::write(dir.join("c.workflow.yaml"), "apiVersion: smeltd/v1\nkind: Workflow\nname: c\ntasks: [{ id: s, type: start }]\nedges: []\n").expect("child");
        for (ty, key, file) in [("pipeline_executor", "pipeline", "c.pipeline.yaml"), ("workflow_executor", "workflow", "c.workflow.yaml")] {
            let cfg = json!({ key: dir.join(file).to_string_lossy(), "group_size": group });
            let d = run(ty, cfg, Some(&input), Vec::new(), &[])?;
            conserved(ty, &d, &input, 0)?;
            in_order(ty, &d.batches)?;
        }
    }
}
