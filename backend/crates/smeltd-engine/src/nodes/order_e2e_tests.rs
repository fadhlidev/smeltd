//! End-to-end runs of the ordering, grouping and joining nodes.

use super::e2e_tests::{counts, run};
use crate::report::{RunStatus, StepStatus};

/// `sort` orders grid records so the first one after it is the largest key.
#[tokio::test]
async fn sort_orders_records() {
    let r = run(
        "[{ id: grid, type: data_grid,
            fields: [{ name: k, type: integer }, { name: s, type: string }],
            rows: [[3, c], [1, a], [2, b], [1, z]] },
          { id: order, type: sort, fields: [{ name: k, order: descending }, { name: s }] },
          { id: seq, type: add_sequence, field: n },
          { id: first, type: filter_records, condition: { field: n, op: eq, value: 1 } },
          { id: top, type: filter_records, condition: { field: k, op: eq, value: 3 } },
          { id: ok, type: dummy }]",
        "[{ from: grid, to: order }, { from: order, to: seq }, { from: seq, to: first },
          { from: first, to: top, port: \"true\" }, { from: top, to: ok, port: \"true\" }]",
    )
    .await;
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.first_error());
    let c = counts(&r);
    assert_eq!(c[1], ("order", StepStatus::Succeeded, 4, 4));
    assert_eq!(c[5], ("ok", StepStatus::Succeeded, 1, 0));
}

/// `unique_rows_hash` keeps one record per key in any order, and sorted
/// input through `unique_rows_sorted` counts each key's records.
#[tokio::test]
async fn unique_rows_keep_one_per_key() {
    let r = run(
        "[{ id: grid, type: data_grid,
            fields: [{ name: k, type: integer }, { name: s, type: string }],
            rows: [[2, b], [1, a], [2, c], [1, d], [3, e]] },
          { id: hash, type: unique_rows_hash, fields: [k], reject_duplicates: true },
          { id: dup, type: dummy },
          { id: order, type: sort, fields: [{ name: k }] },
          { id: sorted, type: unique_rows_sorted, fields: [k], count_field: n },
          { id: twice, type: filter_records, condition: { field: n, op: eq, value: 2 } },
          { id: ok, type: dummy },
          { id: grid2, type: data_grid,
            fields: [{ name: k, type: integer }], rows: [[2], [1], [2], [1], [1]] },
          { id: order2, type: sort, fields: [{ name: k }] },
          { id: counted, type: unique_rows_sorted, count_field: n },
          { id: three, type: filter_records, condition: { field: n, op: eq, value: 3 } },
          { id: ok2, type: dummy }]",
        "[{ from: grid, to: hash }, { from: hash, to: dup, kind: error },
          { from: hash, to: order }, { from: order, to: sorted }, { from: sorted, to: twice },
          { from: twice, to: ok, port: \"false\" },
          { from: grid2, to: order2 }, { from: order2, to: counted },
          { from: counted, to: three }, { from: three, to: ok2, port: \"true\" }]",
    )
    .await;
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.first_error());
    let c = counts(&r);
    assert_eq!(c[1], ("hash", StepStatus::Succeeded, 5, 3));
    assert_eq!(c[2], ("dup", StepStatus::Succeeded, 2, 0));
    assert_eq!(c[6], ("ok", StepStatus::Succeeded, 3, 0));
    assert_eq!(c[11], ("ok2", StepStatus::Succeeded, 1, 0));
}

/// `memory_group_by` totals unsorted records per key; `group_by` does the
/// same on sorted input, one record per key.
#[tokio::test]
async fn group_by_totals_per_key() {
    let r = run(
        "[{ id: grid, type: data_grid,
            fields: [{ name: k, type: string }, { name: v, type: integer }],
            rows: [[b, 1], [a, 2], [b, 3], [a, 4], [c, 5]] },
          { id: mem, type: memory_group_by, group: [k],
            aggregates: [{ name: t, op: sum, field: v }, { name: n, op: count_rows }] },
          { id: big, type: filter_records, condition: { field: t, op: eq, value: 6 } },
          { id: ok, type: dummy },
          { id: order, type: sort, fields: [{ name: k }] },
          { id: grp, type: group_by, group: [k],
            aggregates: [{ name: vs, op: concat, field: v, separator: \"+\" }] },
          { id: two, type: filter_records, condition: { field: vs, op: eq, value: \"1+3\" } },
          { id: ok2, type: dummy }]",
        "[{ from: grid, to: mem }, { from: mem, to: big }, { from: big, to: ok, port: \"true\" },
          { from: grid, to: order }, { from: order, to: grp }, { from: grp, to: two },
          { from: two, to: ok2, port: \"true\" }]",
    )
    .await;
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.first_error());
    let c = counts(&r);
    assert_eq!(c[1], ("mem", StepStatus::Succeeded, 5, 3));
    assert_eq!(c[3], ("ok", StepStatus::Succeeded, 1, 0));
    assert_eq!(c[5], ("grp", StepStatus::Succeeded, 5, 3));
    assert_eq!(c[7], ("ok2", StepStatus::Succeeded, 1, 0));
}

/// `merge_join` matches sorted orders with sorted customers on their keys;
/// the left join keeps the order without a customer.
#[tokio::test]
async fn merge_join_matches_sorted_inputs() {
    let r = run(
        "[{ id: orders, type: data_grid,
            fields: [{ name: cust, type: integer }, { name: o, type: string }],
            rows: [[2, x], [1, y], [9, z], [2, w]] },
          { id: o_sorted, type: sort, fields: [{ name: cust }] },
          { id: custs, type: data_grid,
            fields: [{ name: id, type: integer }, { name: name, type: string }],
            rows: [[2, bob], [1, ann]] },
          { id: c_sorted, type: sort, fields: [{ name: id }] },
          { id: join, type: merge_join, left_keys: [cust], right_keys: [id], join: left },
          { id: bob, type: filter_records, condition: { field: name, op: eq, value: bob } },
          { id: ok, type: dummy }]",
        "[{ from: orders, to: o_sorted }, { from: custs, to: c_sorted },
          { from: o_sorted, to: join, input: left }, { from: c_sorted, to: join, input: right },
          { from: join, to: bob }, { from: bob, to: ok, port: \"true\" }]",
    )
    .await;
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.first_error());
    let c = counts(&r);
    assert_eq!(c[4], ("join", StepStatus::Succeeded, 6, 4));
    assert_eq!(c[6], ("ok", StepStatus::Succeeded, 2, 0));
}

/// `stream_lookup` adds customer names to orders from another stream;
/// orders of unknown customers go down the error link.
#[tokio::test]
async fn stream_lookup_enriches_records() {
    let r = run(
        "[{ id: orders, type: data_grid,
            fields: [{ name: cust, type: integer }, { name: o, type: string }],
            rows: [[2, x], [1, y], [9, z], [2, w]] },
          { id: custs, type: data_grid,
            fields: [{ name: id, type: integer }, { name: name, type: string }],
            rows: [[2, bob], [1, ann]] },
          { id: look, type: stream_lookup, keys: [{ name: cust, lookup: id }],
            values: [{ field: name }], missing: reject },
          { id: lost, type: dummy },
          { id: bob, type: filter_records, condition: { field: name, op: eq, value: bob } },
          { id: ok, type: dummy }]",
        "[{ from: custs, to: look, input: lookup }, { from: orders, to: look },
          { from: look, to: lost, kind: error },
          { from: look, to: bob }, { from: bob, to: ok, port: \"true\" }]",
    )
    .await;
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.first_error());
    let c = counts(&r);
    assert_eq!(c[2], ("look", StepStatus::Succeeded, 6, 3));
    assert_eq!(c[3], ("lost", StepStatus::Succeeded, 1, 0));
    assert_eq!(c[5], ("ok", StepStatus::Succeeded, 2, 0));
}

/// `sorted_merge` merges three sorted branches into one globally sorted stream.
#[tokio::test]
async fn sorted_merge_combines_sorted_inputs() {
    let r = run(
        "[{ id: a, type: data_grid,
            fields: [{ name: k, type: integer }, { name: src, type: string }],
            rows: [[5, a], [1, a]] },
          { id: sa, type: sort, fields: [{ name: k }] },
          { id: b, type: data_grid,
            fields: [{ name: k, type: integer }, { name: src, type: string }],
            rows: [[4, b], [2, b]] },
          { id: sb, type: sort, fields: [{ name: k }] },
          { id: c, type: data_grid,
            fields: [{ name: k, type: integer }, { name: src, type: string }],
            rows: [[3, c]] },
          { id: sc, type: sort, fields: [{ name: k }] },
          { id: merge, type: sorted_merge, fields: [{ name: k }] },
          { id: seq, type: add_sequence, field: n },
          { id: check, type: filter_records, condition: { field: n, op: eq, other: k } },
          { id: ok, type: dummy }]",
        "[{ from: a, to: sa }, { from: b, to: sb }, { from: c, to: sc },
          { from: sa, to: merge }, { from: sb, to: merge }, { from: sc, to: merge },
          { from: merge, to: seq }, { from: seq, to: check },
          { from: check, to: ok, port: \"true\" }]",
    )
    .await;
    assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.first_error());
    let c = counts(&r);
    assert_eq!(c[6], ("merge", StepStatus::Succeeded, 5, 5));
    assert_eq!(c[9], ("ok", StepStatus::Succeeded, 5, 0));
}
