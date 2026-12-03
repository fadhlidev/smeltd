//! Nodes that match records of two streams: each incoming record is still
//! accounted for, joined, kept with nulls or rejected as configured.

use std::collections::{BTreeMap, BTreeSet};

use arrow_array::RecordBatch;
use proptest::prelude::*;
use serde_json::json;

use super::{
    Row, batches, batches_from, column, config, conserved, count, ids, rows, run, sizes, sorted,
};

/// Records per key of `rows`, null keys left out (they match nothing).
fn per_key(rows: &[Row]) -> BTreeMap<i64, u64> {
    let mut m = BTreeMap::new();
    for k in rows.iter().filter_map(|r| r.0) {
        *m.entry(k).or_insert(0) += 1;
    }
    m
}

/// Ids in field `name` of `batches`, nulls (the other side's padding) left out.
fn side_ids(batches: &[RecordBatch], name: &str) -> Vec<i64> {
    let mut v: Vec<_> = column(batches, name).into_iter().flatten().collect();
    v.sort_unstable();
    v
}

proptest! {
    #![proptest_config(config())]

    /// `stream_lookup` with `missing: reject` sends each main record once,
    /// with the lookup values, or rejects it; lookup records count as read.
    #[test]
    fn stream_lookup_keeps_or_rejects_each_record(rows in rows(), keys in prop::collection::btree_set(0_i64..5, 0..5), sizes in sizes()) {
        let input = batches(&rows, &sizes);
        let lookup_rows: Vec<Row> = keys.iter().map(|k| (Some(*k), Some("found"))).collect();
        let lookup = batches_from(&lookup_rows, &sizes, 1_000);
        let cfg = json!({ "keys": [{ "name": "k" }],
            "values": [{ "field": "s", "name": "found" }], "missing": "reject" });
        let d = run("stream_lookup", cfg, Some(&input), vec![("lookup", lookup.clone())], &[])?;
        conserved("stream_lookup", &d, &input, count(&lookup))?;
        let matched = rows.iter().filter(|r| r.0.is_some_and(|k| keys.contains(&k))).count();
        prop_assert_eq!(d.records_out, u64::try_from(matched).expect("fits"));
    }

    /// A full `merge_join` sends every pair of records with equal keys and
    /// every record without a match once; each left and right record shows
    /// up, and nothing else does.
    #[test]
    fn merge_join_pairs_every_record(left in rows(), right in rows(), sizes in sizes()) {
        let (left, right) = (sorted(left), sorted(right));
        let l = batches(&left, &sizes);
        let r = batches_from(&right, &sizes, 1_000);
        let cfg = json!({ "left_keys": ["k"], "right_keys": ["k"], "join": "full", "right_prefix": "r_" });
        let d = run("merge_join", cfg, None, vec![("left", l.clone()), ("right", r.clone())], &[])?;
        prop_assert_eq!(d.records_in, count(&l) + count(&r));
        prop_assert_eq!(d.records_out, count(&d.batches));
        let (lk, rk) = (per_key(&left), per_key(&right));
        let pairs: u64 = lk.iter().map(|(k, n)| n * rk.get(k).copied().unwrap_or(0)).sum();
        let lone = |rows: &[Row], other: &BTreeMap<i64, u64>| {
            let n = rows.iter().filter(|r| r.0.is_none_or(|k| !other.contains_key(&k))).count();
            u64::try_from(n).expect("fits")
        };
        prop_assert_eq!(d.records_out, pairs + lone(&left, &rk) + lone(&right, &lk));
        // Right ids start at 1000, so both sides fit one set. With a side
        // that had no records the other side's fields keep their names.
        let mut want: BTreeSet<i64> = ids(&l).into_iter().collect();
        want.extend(ids(&r));
        let mut got: BTreeSet<i64> = side_ids(&d.batches, "id").into_iter().collect();
        if d.batches.iter().any(|b| b.column_by_name("r_id").is_some()) {
            got.extend(side_ids(&d.batches, "r_id"));
        }
        prop_assert_eq!(got, want);
    }

    /// `join_records_cartesian_product` sends each main record once per
    /// other record, main by main, the other records in arrival order.
    #[test]
    fn cartesian_product_pairs_all(main in rows(), other in rows(), sizes in sizes()) {
        let m = batches(&main, &sizes);
        let o = batches_from(&other, &sizes, 1_000);
        let cfg = json!({ "other_prefix": "o_" });
        let d = run("join_records_cartesian_product", cfg, Some(&m), vec![("other", o.clone())], &[])?;
        prop_assert_eq!(d.records_in, count(&m) + count(&o));
        prop_assert_eq!(d.records_out, count(&m) * count(&o));
        prop_assert_eq!(d.records_out, count(&d.batches));
        let (mi, oi) = (ids(&m), ids(&o));
        let want_main: Vec<i64> = mi.iter().flat_map(|i| oi.iter().map(move |_| *i)).collect();
        let want_other: Vec<i64> = mi.iter().flat_map(|_| oi.iter().copied()).collect();
        prop_assert_eq!(ids(&d.batches), want_main);
        let got_other: Vec<i64> = column(&d.batches, "o_id").into_iter().flatten().collect();
        prop_assert_eq!(got_other, want_other);
    }
}
