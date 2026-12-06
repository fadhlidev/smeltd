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

/// `rows` with each key once (the first record of it kept), ordered by key
/// with nulls last: what `merge_records_diff` needs.
fn unique_sorted(rows: Vec<Row>) -> Vec<Row> {
    let mut seen = BTreeSet::new();
    sorted(rows.into_iter().filter(|r| seen.insert(r.0)).collect())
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

    /// `merge_records_diff` sends every main record once and every
    /// reference record whose key the main input lacks once; the rest are
    /// only read. Each flag fits the keys and compared values.
    #[test]
    fn merge_records_diff_flags_every_record(main in rows(), reference in rows(), sizes in sizes()) {
        let (main, reference) = (unique_sorted(main), unique_sorted(reference));
        let m = batches(&main, &sizes);
        let r = batches_from(&reference, &sizes, 1_000);
        let cfg = json!({ "keys": ["k"], "values": ["s"] });
        let d = run("merge_records_diff", cfg, Some(&m), vec![("reference", r.clone())], &[])?;
        prop_assert_eq!(d.records_in, count(&m) + count(&r));
        prop_assert_eq!(d.records_out, count(&d.batches));
        let old: BTreeMap<Option<i64>, (i64, Option<&str>)> =
            reference.iter().zip(1_000..).map(|(row, id)| (row.0, (id, row.1))).collect();
        let new: BTreeSet<Option<i64>> = main.iter().map(|row| row.0).collect();
        let mut want: Vec<(i64, &str)> = Vec::new();
        for (row, id) in main.iter().zip(0..) {
            let flag = match old.get(&row.0) {
                None => "new",
                Some((_, s)) if *s == row.1 => "identical",
                Some(_) => "changed",
            };
            want.push((id, flag));
        }
        want.extend(old.iter().filter(|(k, _)| !new.contains(*k)).map(|(_, (id, _))| (*id, "deleted")));
        want.sort_unstable();
        let flags: Vec<String> = d.batches.iter().flat_map(|b| {
            let c = b.column_by_name("flag").expect("flag");
            let c = c.as_any().downcast_ref::<arrow_array::StringArray>().expect("text");
            c.iter().map(|v| v.expect("flag set").to_owned()).collect::<Vec<_>>()
        }).collect();
        let mut got: Vec<(i64, &str)> = ids(&d.batches).into_iter().zip(flags.iter().map(String::as_str)).collect();
        got.sort_unstable();
        prop_assert_eq!(got, want);
    }

    /// `sorted_merge` sends every record of every sorted input stream once,
    /// in key order (nulls last) with ties broken in stream order.
    #[test]
    fn sorted_merge_merges_every_record(a in rows(), b in rows(), c in rows(), sizes in sizes()) {
        let (a, b, c) = (sorted(a), sorted(b), sorted(c));
        let ba = batches_from(&a, &sizes, 0);
        let bb = batches_from(&b, &sizes, 1_000);
        let bc = batches_from(&c, &sizes, 2_000);
        let cfg = json!({ "fields": [{ "name": "k" }] });
        let streams = vec![("a", ba.clone()), ("b", bb.clone()), ("c", bc.clone())];
        let d = super::block_on(crate::pipeline::run_detached_streams(
            super::node("sorted_merge", cfg),
            streams,
            &[],
        ))
        .map_err(|e| proptest::test_runner::TestCaseError::fail(format!("sorted_merge failed: {e}")))?;
        let total = count(&ba) + count(&bb) + count(&bc);
        prop_assert_eq!(d.records_in, total);
        prop_assert_eq!(d.records_out, total);
        prop_assert_eq!(d.records_out, count(&d.batches));
        // Expected order: sorted by (k is null, k, stream_idx, arrival_idx).
        let mut expected: Vec<(bool, Option<i64>, usize, i64)> = Vec::new();
        for (stream_idx, (rows, base)) in [(&a, 0_i64), (&b, 1_000), (&c, 2_000)].into_iter().enumerate() {
            for (row, id) in rows.iter().zip(base..) {
                expected.push((row.0.is_none(), row.0, stream_idx, id));
            }
        }
        expected.sort();
        let want_ids: Vec<i64> = expected.into_iter().map(|(_, _, _, id)| id).collect();
        prop_assert_eq!(ids(&d.batches), want_ids);
    }

    /// `http_client`, `http_post`, and `rest_client_step` account for every
    /// incoming record once (sent or rejected) in arrival order.
    #[test]
    fn http_nodes_conserve_every_record(rows in prop::collection::vec((prop::option::of(0_i64..5), prop::option::of(prop::sample::select(super::TEXTS.as_slice()))), 0..12), sizes in sizes()) {
        let input = batches(&rows, &sizes);
        super::block_on(async {
            use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
            let addr = listener.local_addr().expect("addr");
            let srv = tokio::spawn(async move {
                while let Ok((mut sock, _)) = listener.accept().await {
                    tokio::spawn(async move {
                        let mut buf = [0u8; 2048];
                        let _ = sock.read(&mut buf).await;
                        let _ = sock.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok").await;
                    });
                }
            });
            let url = format!("http://{addr}/ping");
            for (ty, cfg) in [
                ("http_client", json!({ "url": url, "query": [{ "field": "k" }] })),
                ("http_post", json!({ "url": url, "body_field": "s" })),
                ("rest_client_step", json!({ "url": url, "method": "PATCH", "body_field": "s" })),
            ] {
                let d = super::run_async(ty, cfg, Some(&input), Vec::new(), &[]).await?;
                conserved(ty, &d, &input, 0)?;
                super::in_order(ty, &d.batches)?;
            }
            srv.abort();
            Ok::<_, proptest::test_runner::TestCaseError>(())
        })?;
    }
}
