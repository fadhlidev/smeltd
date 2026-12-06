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
            let lite = LiteFile::new("prop", "sync", "CREATE TABLE t (k INTEGER PRIMARY KEY, id INTEGER, s TEXT);
                INSERT INTO t (k) VALUES (0), (1), (2)").await;
            let sync_in: Vec<arrow_array::RecordBatch> = input
                .iter()
                .map(|b| {
                    let flags: arrow_array::ArrayRef = std::sync::Arc::new(
                        arrow_array::StringArray::from(vec!["changed"; b.num_rows()]),
                    );
                    let mut fields: Vec<_> = b.schema().fields().iter().cloned().collect();
                    fields.push(std::sync::Arc::new(arrow_schema::Field::new("flag", arrow_schema::DataType::Utf8, true)));
                    let mut cols = b.columns().to_vec();
                    cols.push(flags);
                    arrow_array::RecordBatch::try_new(std::sync::Arc::new(arrow_schema::Schema::new(fields)), cols).expect("sync batch")
                })
                .collect();
            let cfg = json!({ "connection": lite.server.connection, "table": "t", "keys": [{ "name": "k" }] });
            let d = run_async("synchronize_after_merge", cfg, Some(&sync_in), Vec::new(), &[]).await?;
            conserved("synchronize_after_merge", &d, &sync_in, 0)?;
            let nulls = rows.iter().filter(|r| r.0.is_none()).count();
            prop_assert_eq!(d.records_error, u64::try_from(nulls).expect("fits"), "synchronize_after_merge");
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

            let cfg = json!({ "connection": conn,
                "sql": "SELECT name FROM ref WHERE k = ?",
                "params": [{ "name": "k" }], "outer": true });
            let d = run_async("database_join", cfg, Some(&input), Vec::new(), &[]).await?;
            conserved("database_join", &d, &input, 0)?;

            // Add a valid SQL text column `q` per record for `dynamic_sql_record`.
            let dyn_in: Vec<arrow_array::RecordBatch> = input
                .iter()
                .map(|b| {
                    let qs: arrow_array::ArrayRef = std::sync::Arc::new(
                        arrow_array::StringArray::from(vec!["SELECT name FROM ref WHERE k = 1"; b.num_rows()]),
                    );
                    let mut fields: Vec<_> = b.schema().fields().iter().cloned().collect();
                    fields.push(std::sync::Arc::new(arrow_schema::Field::new("q", arrow_schema::DataType::Utf8, true)));
                    let mut cols = b.columns().to_vec();
                    cols.push(qs);
                    arrow_array::RecordBatch::try_new(std::sync::Arc::new(arrow_schema::Schema::new(fields)), cols).expect("dyn batch")
                })
                .collect();
            let cfg = json!({ "connection": conn, "sql_field": "q",
                "template_sql": "SELECT name FROM ref WHERE 1 = 0", "outer": true });
            let d = run_async("dynamic_sql_record", cfg, Some(&dyn_in), Vec::new(), &[]).await?;
            conserved("dynamic_sql_record", &d, &dyn_in, 0)?;

            let cfg = json!({ "connection": conn, "sql_field": "q" });
            let d = run_async("execute_record_sql_script", cfg, Some(&dyn_in), Vec::new(), &[]).await?;
            conserved("execute_record_sql_script", &d, &dyn_in, 0)?;

            let combo_lite = LiteFile::new(
                "prop",
                "combo",
                "CREATE TABLE junk (tk INTEGER PRIMARY KEY, k INTEGER, s TEXT)",
            )
            .await;
            let cfg = json!({ "connection": combo_lite.server.connection, "table": "junk",
                "keys": [{ "name": "k" }, { "name": "s" }], "technical_key": "tk" });
            let d = run_async("combination_lookup_update", cfg, Some(&input), Vec::new(), &[]).await?;
            conserved("combination_lookup_update", &d, &input, 0)?;

            let dim_lite = LiteFile::new(
                "prop",
                "dim",
                "CREATE TABLE dim (tk INTEGER PRIMARY KEY, version INTEGER, date_from TEXT, date_to TEXT, k INTEGER, s TEXT)",
            )
            .await;
            let cfg = json!({ "connection": dim_lite.server.connection, "table": "dim",
                "keys": [{ "name": "k" }], "technical_key": "tk",
                "fields": [{ "name": "s", "update": "insert" }] });
            let d = run_async("dimension_lookup_update", cfg, Some(&input), Vec::new(), &[]).await?;
            conserved("dimension_lookup_update", &d, &input, 0)?;

            let cmp_cfg = json!({ "reference_connection": conn, "reference_table": "ref",
                "compare_table": "ref", "key_fields": ["k"] });
            let d = run_async("table_compare", cmp_cfg, Some(&input), Vec::new(), &[]).await?;
            conserved("table_compare", &d, &input, 0)?;

            let bulk_lite = LiteFile::new(
                "prop",
                "bulk",
                "CREATE TABLE t (id INTEGER PRIMARY KEY, k INTEGER, s TEXT)",
            )
            .await;
            let pg_bulk_cfg = json!({ "connection": bulk_lite.server.connection, "table": "t", "load_action": "truncate" });
            let d = run_async("postgresql_bulk_loader", pg_bulk_cfg, Some(&input), Vec::new(), &[]).await?;
            conserved("postgresql_bulk_loader", &d, &input, 0)?;

            let my_bulk_cfg = json!({ "connection": bulk_lite.server.connection, "table": "t", "load_action": "replace" });
            let d = run_async("mysql_bulk_loader", my_bulk_cfg, Some(&input), Vec::new(), &[]).await?;
            conserved("mysql_bulk_loader", &d, &input, 0)?;

            // SQLite has no stored procedures: `call_db_procedure` fails clearly rather than silently dropping records.
            let proc_cfg = json!({ "connection": conn, "procedure": "p" });
            let proc_res = crate::pipeline::run_detached_rejecting(
                super::node("call_db_procedure", proc_cfg),
                Some(input.clone()),
                Vec::new(),
                &[],
            )
            .await;
            prop_assert!(proc_res.is_err(), "call_db_procedure refuses sqlite");
            Ok(())
        })?;
    }
}
