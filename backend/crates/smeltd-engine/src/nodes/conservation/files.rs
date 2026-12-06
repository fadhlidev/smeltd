//! Sources, and writers that pass records on: sources send what their
//! settings or files hold, writers send on what they wrote, and a file
//! written then read back holds every record once.

use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use proptest::prelude::*;
use serde_json::{Value, json};

use super::{batches, block_on, config, conserved, count, ids, node, rows, run, scratch, sizes};
use crate::nodes::file_read::tests::text;
use crate::pipeline::{run_detached_after, run_detached_in_task};
use crate::result::TaskResult;

/// Fields of the generated records, as file readers declare them.
fn fields() -> Value {
    json!([{ "name": "id", "type": "integer" }, { "name": "k", "type": "integer" }, { "name": "s" }])
}

proptest! {
    #![proptest_config(config())]

    /// Text, JSON and Excel writers send on every record they get, and the
    /// matching reader gets every one of them back, once and in order.
    #[test]
    fn written_files_read_back_whole(rows in rows(), sizes in sizes()) {
        let input = batches(&rows, &sizes);
        let dir = scratch("files");
        let file = |name: &str| text(&dir.join(name));
        let pairs = [
            ("text_file_output", json!({ "file": file("t.csv"), "header": true }),
             "csv_file_input", json!({ "file": file("t.csv"), "header": true, "fields": fields() })),
            ("text_file_output", json!({ "file": file("u.txt"), "header": false, "delimiter": ";" }),
             "text_file_input", json!({ "file": file("u.txt"), "header": false, "delimiter": ";", "fields": fields() })),
            ("json_output", json!({ "file": file("j.json") }),
             "json_input", json!({ "file": file("j.json"), "fields": [
                 { "name": "id", "path": "$[*].id", "type": "integer" }] })),
            ("excel_output", json!({ "file": file("x.xlsx"), "header": true }),
             "excel_input", json!({ "file": file("x.xlsx"), "header": true, "fields": fields() })),
            ("xml_output", json!({ "file": file("x.xml") }),
             "get_data_from_xml", json!({ "file": file("x.xml"), "loop_xpath": "/rows/row",
                 "fields": [{ "name": "id", "xpath": "id", "type": "integer" }] })),
            ("parquet_output", json!({ "file": file("p.parquet") }),
             "parquet_input", json!({ "file": file("p.parquet") })),
        ];
        for (writer, wcfg, reader, rcfg) in pairs {
            let d = run(writer, wcfg, Some(&input), Vec::new(), &[])?;
            conserved(writer, &d, &input, 0)?;
            let back = run(reader, rcfg, None, Vec::new(), &[])?;
            prop_assert_eq!(back.records_error, 0, "{} rejected", reader);
            prop_assert_eq!(back.records_out, count(&input), "{} records", reader);
            prop_assert_eq!(ids(&back.batches), ids(&input), "{} ids", reader);
        }
        let h = run("hierarchical_json_output", json!({ "file": file("h.json") }), Some(&input), Vec::new(), &[])?;
        conserved("hierarchical_json_output", &h, &input, 0)?;
        let z = run("zip_file", json!({ "source_field": "s", "target_file": file("z.zip") }), Some(&input), Vec::new(), &[])?;
        conserved("zip_file", &z, &input, 0)?;
        let _s3_out = node("s3_file_output", json!({ "bucket": "b", "key": "out.csv" }));
        let _kc = node("kafka_consumer", json!({ "brokers": ["localhost:9092"], "topic": "t" }));
        let _kp = node("kafka_producer", json!({ "brokers": ["localhost:9092"], "topic": "t", "message_field": "s" }));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// `json_input` on a field: each record is repeated once per document
    /// match (one here) or rejected when its text isn't JSON.
    #[test]
    fn json_input_on_a_field_keeps_each_record(rows in rows(), sizes in sizes()) {
        let input = batches(&rows, &sizes);
        let cfg = json!({ "source_field": "s", "fields": [{ "name": "v", "path": "$" }] });
        let d = run("json_input", cfg, Some(&input), Vec::new(), &[])?;
        conserved("json_input", &d, &input, 0)?;

        let cfg = json!({ "source_field": "s", "target_field": "doc" });
        let d = run("hierarchical_json_input", cfg, Some(&input), Vec::new(), &[])?;
        conserved("hierarchical_json_input", &d, &input, 0)?;

        let cfg = json!({ "source_field": "s", "fields": [{ "name": "v", "path": "$" }] });
        let d = run("extract_to_records", cfg, Some(&input), Vec::new(), &[])?;
        conserved("extract_to_records", &d, &input, 0)?;

        let cfg = json!({ "source_field": "s", "loop_xpath": "/x", "fields": [{ "name": "v", "xpath": "." }] });
        let d = run("get_data_from_xml", cfg, Some(&input), Vec::new(), &[])?;
        conserved("get_data_from_xml", &d, &input, 0)?;
    }

    /// `fixed_file_input` reads back every fixed-width line once; `get_file_names`
    /// lists every created file once; `s3_csv_input` validates its S3 config.
    #[test]
    fn fixed_and_file_listing_conserve_entries(n in 0_usize..25) {
        let dir = scratch("fixed-list");
        let fixed_path = dir.join("fixed.txt");
        let body: String = (0..n).map(|i| format!("{i:>6}\n")).collect();
        std::fs::write(&fixed_path, body).expect("write fixed");
        let d = run(
            "fixed_file_input",
            json!({ "file": text(&fixed_path), "fields": [{ "name": "id", "type": "integer", "width": 6 }] }),
            None,
            Vec::new(),
            &[],
        )?;
        prop_assert_eq!(d.records_out, n as u64);
        prop_assert_eq!(ids(&d.batches), (0..n as i64).collect::<Vec<_>>());

        let list_dir = dir.join("items");
        std::fs::create_dir(&list_dir).expect("items dir");
        for i in 0..n {
            std::fs::write(list_dir.join(format!("f{i:02}.dat")), "x").expect("file");
        }
        let d = run(
            "get_file_names",
            json!({ "paths": [{ "path": text(&list_dir) }] }),
            None,
            Vec::new(),
            &[],
        )?;
        prop_assert_eq!(d.records_out, n as u64);

        // `s3_csv_input` builds cleanly with bucket+key (network read is outside local proptest).
        let _s3 = node("s3_csv_input", json!({
            "bucket": "b", "key": "k.csv", "fields": [{ "name": "id", "type": "integer" }]
        }));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Sources send exactly what they were set up with: a grid its rows,
    /// a generator `limit` records, `from_result` the previous task's
    /// records.
    #[test]
    fn sources_send_what_they_hold(rows in rows(), sizes in sizes(), limit in 0_u64..3_000) {
        let grid: Vec<_> = (0..rows.len()).map(|i| json!([i])).collect();
        let cfg = json!({ "fields": [{ "name": "id", "type": "integer" }], "rows": grid });
        let d = run("data_grid", cfg, None, Vec::new(), &[])?;
        prop_assert_eq!(ids(&d.batches), (0..).take(rows.len()).collect::<Vec<i64>>());

        let cfg = json!({ "limit": limit, "fields": [{ "name": "s", "value": "z" }] });
        let d = run("generate_records", cfg, None, Vec::new(), &[])?;
        prop_assert_eq!((d.records_out, count(&d.batches)), (limit, limit));

        let input = batches(&rows, &sizes);
        let d = block_on(run_detached_after(node("from_result", json!({})), input.clone(), &[]))
            .map_err(|e| TestCaseError::fail(e.to_string()))?;
        prop_assert_eq!(ids(&d.batches), ids(&input));
        prop_assert_eq!(d.records_out, count(&input));
    }

    /// `get_files_from_result` sends one record per previous file, in the
    /// order the previous task listed them.
    #[test]
    fn previous_files_each_become_one_record(n in 0_usize..3_000) {
        let files: Vec<std::path::PathBuf> = (0..n).map(|i| format!("/f/{i}.csv").into()).collect();
        let previous = TaskResult { files: files.clone(), ..TaskResult::default() };
        let (d, _) = block_on(run_detached_in_task(
            node("get_files_from_result", json!({})), None, previous, &[],
        ))
        .map_err(|e| TestCaseError::fail(e.to_string()))?;
        prop_assert_eq!(d.records_out, n as u64);
        let paths: Vec<String> = d.batches.iter()
            .flat_map(|b| b.column(0).as_string::<i32>().iter().map(|s| s.unwrap_or_default().to_owned()).collect::<Vec<_>>())
            .collect();
        let want: Vec<String> = files.iter().map(|f| f.display().to_string()).collect();
        prop_assert_eq!(paths, want);
    }

    /// `set_files_in_result` passes on every record once, in order, and
    /// adds exactly the named files, in record order.
    #[test]
    fn set_files_keeps_each_record(rows in rows(), sizes in sizes()) {
        let input: Vec<RecordBatch> = batches(&rows, &sizes).iter().map(named).collect();
        let (d, added) = block_on(run_detached_in_task(
            node("set_files_in_result", json!({ "field": "s" })), Some(input.clone()), TaskResult::default(), &[],
        ))
        .map_err(|e| TestCaseError::fail(e.to_string()))?;
        conserved("set_files_in_result", &d, &input, 0)?;
        prop_assert_eq!(ids(&d.batches), ids(&input));
        let want: Vec<std::path::PathBuf> = input.iter()
            .flat_map(|b| b.column(2).as_string::<i32>().iter().flatten().filter(|s| !s.is_empty()).map(std::path::PathBuf::from).collect::<Vec<_>>())
            .collect();
        prop_assert_eq!(added.files, want);
    }
}

/// `b` with its text `s` turned into absolute file names (`/f/<s>`), nulls
/// and empty text kept as they are.
fn named(b: &RecordBatch) -> RecordBatch {
    let s: arrow_array::StringArray = b
        .column(2)
        .as_string::<i32>()
        .iter()
        .map(|v| {
            v.map(|t| {
                if t.is_empty() {
                    String::new()
                } else {
                    format!("/f/{t}")
                }
            })
        })
        .collect();
    let mut cols = b.columns().to_vec();
    cols[2] = std::sync::Arc::new(s);
    RecordBatch::try_new(b.schema(), cols).expect("same shape")
}
