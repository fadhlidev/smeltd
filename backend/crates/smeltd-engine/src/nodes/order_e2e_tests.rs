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
