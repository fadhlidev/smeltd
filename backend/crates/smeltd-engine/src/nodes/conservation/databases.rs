//! Database nodes on a fresh SQLite file per case: what they send on and
//! reject adds up to what came in, and the table shows exactly the records
//! they report as written.

use std::collections::BTreeMap;

use proptest::prelude::*;
use serde_json::json;

use super::{Row, batches, block_on, config, conserved, count, ids, rows, run_async, sizes};
use crate::nodes::testservers::{LiteFile, texts};

/// `(k, id)` pairs an upsert keyed on `k` leaves: the last record of each
/// non-null key.
fn last_per_key(rows: &[Row]) -> Vec<String> {
    let mut m = BTreeMap::new();
    for (id, r) in rows.iter().enumerate() {
        if let Some(k) = r.0 {
            m.insert(k, id);
        }
    }
    m.iter().map(|(k, id)| format!("{k}:{id}")).collect()
}

proptest! {
    #![proptest_config(config())]

    /// `table_output` writes each record or rejects it (text in an integer
    /// column); `table_input` reads back exactly the written ones.
    #[test]
    fn table_output_writes_or_rejects_each_record(rows in rows(), sizes in sizes()) {
        let input = batches(&rows, &sizes);
        block_on(async {
            let lite = LiteFile::new("prop", "out", "CREATE TABLE t (id INTEGER PRIMARY KEY, k INTEGER, s INTEGER)").await;
            let cfg = json!({ "connection": lite.server.connection, "table": "t" });
            let d = run_async("table_output", cfg, Some(&input), Vec::new(), &[]).await?;
            conserved("table_output", &d, &input, 0)?;
            let cfg = json!({ "connection": lite.server.connection, "sql": "SELECT id FROM t ORDER BY id" });
            let back = run_async("table_input", cfg, None, Vec::new(), &[]).await?;
            let mut sent = ids(&d.batches);
            sent.sort_unstable();
            prop_assert_eq!(ids(&back.batches), sent);
            Ok(())
        })?;
    }

    /// `upsert` keyed on `k` sends on every record with a key, rejects the
    /// ones without, and leaves the last record of each key in the table.
    #[test]
    fn upsert_keeps_the_last_record_per_key(rows in rows(), sizes in sizes()) {
        let input = batches(&rows, &sizes);
        block_on(async {
            let lite = LiteFile::new("prop", "upsert", "CREATE TABLE t (k INTEGER PRIMARY KEY, id INTEGER, s TEXT)").await;
            let cfg = json!({ "connection": lite.server.connection, "table": "t", "keys": [{ "name": "k" }] });
            let d = run_async("upsert", cfg, Some(&input), Vec::new(), &[]).await?;
            conserved("upsert", &d, &input, 0)?;
            let nulls = rows.iter().filter(|r| r.0.is_none()).count();
            prop_assert_eq!(d.records_error, u64::try_from(nulls).expect("fits"));
            let table = texts(&lite.server, "SELECT CAST(k AS TEXT) || ':' || CAST(id AS TEXT) FROM t ORDER BY k").await;
            prop_assert_eq!(table, last_per_key(&rows));
            Ok(())
        })?;
    }

    /// `update` and `delete` keyed on `k` account for every record: applied
    /// (sent on, matched or not) or rejected for a null key.
    #[test]
    fn keyed_changes_account_for_every_record(rows in rows(), sizes in sizes()) {
        let input = batches(&rows, &sizes);
        block_on(async {
            for ty in ["update", "delete"] {
                let lite = LiteFile::new("prop", ty, "CREATE TABLE t (k INTEGER PRIMARY KEY, id INTEGER, s TEXT);
                    INSERT INTO t (k) VALUES (0), (1), (2)").await;
                let cfg = json!({ "connection": lite.server.connection, "table": "t", "keys": [{ "name": "k" }] });
                let d = run_async(ty, cfg, Some(&input), Vec::new(), &[]).await?;
                conserved(ty, &d, &input, 0)?;
                let nulls = rows.iter().filter(|r| r.0.is_none()).count();
                prop_assert_eq!(d.records_error, u64::try_from(nulls).expect("fits"), "{}", ty);
            }
            Ok(())
        })?;
    }

    /// `database_lookup` with `missing: reject` sends each record once,
    /// with the row's values, or rejects it; `execute_sql_script` per record
    /// runs once for each record and sends each on.
    #[test]
    fn per_record_database_nodes_keep_each_record(rows in rows(), sizes in sizes()) {
        let input = batches(&rows, &sizes);
        block_on(async {
            let lite = LiteFile::new("prop", "per", "CREATE TABLE ref (k INTEGER PRIMARY KEY, name TEXT);
                INSERT INTO ref VALUES (1, 'one'), (3, 'three');
                CREATE TABLE seen (id INTEGER)").await;
            let conn = &lite.server.connection;
            let cfg = json!({ "connection": conn, "table": "ref", "keys": [{ "name": "k" }],
                "values": [{ "column": "name" }], "missing": "reject" });
            let d = run_async("database_lookup", cfg, Some(&input), Vec::new(), &[]).await?;
            conserved("database_lookup", &d, &input, 0)?;
            let hits = rows.iter().filter(|r| matches!(r.0, Some(1 | 3))).count();
            prop_assert_eq!(d.records_out, u64::try_from(hits).expect("fits"));

            let cfg = json!({ "connection": conn, "sql": "INSERT INTO seen (id) VALUES (?)",
                "each_record": true, "params": [{ "name": "id" }] });
            let d = run_async("execute_sql_script", cfg, Some(&input), Vec::new(), &[]).await?;
            conserved("execute_sql_script", &d, &input, 0)?;
            let seen = texts(&lite.server, "SELECT CAST(COUNT(*) AS TEXT) FROM seen").await;
            prop_assert_eq!(seen, [count(&input).to_string()]);
            Ok(())
        })?;
    }
}
