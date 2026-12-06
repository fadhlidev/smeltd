//! Unit tests for `parquet_input`.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, Int64Type};
use arrow_array::{ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray};
use parquet::arrow::ArrowWriter;
use serde_json::json;

use super::{ParquetInput, ParquetInputConfig};
use crate::nodes::testing::{collect, config};
use crate::registry::NodeSpec;

/// Writes `batch` as a Parquet file at `path`.
fn write_parquet(path: &std::path::Path, batch: &RecordBatch) {
    let file = std::fs::File::create(path).expect("create parquet");
    let mut writer = ArrowWriter::try_new(file, batch.schema(), None).expect("writer");
    writer.write(batch).expect("write");
    writer.close().expect("close");
}

/// Sample batch with integer, text, float, and boolean columns (including nulls).
fn sample_batch(offset: i64) -> RecordBatch {
    let id: ArrayRef = Arc::new(Int64Array::from(vec![offset + 1, offset + 2]));
    let name: ArrayRef = Arc::new(StringArray::from(vec![Some("alice"), None]));
    let score: ArrayRef = Arc::new(Float64Array::from(vec![Some(10.5), Some(20.0)]));
    let ok: ArrayRef = Arc::new(BooleanArray::from(vec![Some(true), Some(false)]));
    RecordBatch::try_from_iter([("id", id), ("name", name), ("score", score), ("ok", ok)])
        .expect("sample batch")
}

/// Config validation catches empty file, zero batch_size, empty/duplicate fields, and bad scale.
#[test]
fn checks_config() {
    for bad in [
        json!({ "file": "   " }),
        json!({ "file": "a.parquet", "batch_size": 0 }),
        json!({ "file": "a.parquet", "fields": [] }),
        json!({ "file": "a.parquet", "fields": [{ "name": "" }] }),
        json!({ "file": "a.parquet", "fields": [{ "name": "a" }, { "name": "a" }] }),
        json!({ "file": "a.parquet", "fields": [{ "name": "a", "source": " " }] }),
        json!({ "file": "a.parquet", "fields": [{ "name": "a", "type": "integer", "scale": 2 }] }),
        json!({ "file": "a.parquet", "file_name_field": "a", "fields": [{ "name": "a" }] }),
    ] {
        let cfg: ParquetInputConfig = config(bad);
        assert!(ParquetInput::build(cfg).is_err());
    }
}

/// Reads all columns natively, then tests projection, renaming, casting, globbing, and `file_name_field`.
#[tokio::test]
async fn reads_parquet_files_with_projection_and_glob() {
    let dir = tempfile::tempdir().expect("tempdir");
    let p1 = dir.path().join("part-1.parquet");
    let p2 = dir.path().join("part-2.parquet");
    write_parquet(&p1, &sample_batch(0));
    write_parquet(&p2, &sample_batch(10));

    // Read all columns natively from one file.
    let node = ParquetInput::build(config(json!({
        "file": p1.to_string_lossy()
    })))
    .expect("build");
    let out = collect(node, Vec::new()).await.expect("run");
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].num_columns(), 4);
    assert_eq!(out[0].num_rows(), 2);
    assert_eq!(
        out[0].column(0).as_primitive::<Int64Type>().values(),
        &[1, 2]
    );

    // Glob both files with projection, rename, type cast, and file_name_field.
    let glob = dir.path().join("part-*.parquet");
    let node = ParquetInput::build(config(json!({
        "file": glob.to_string_lossy(),
        "batch_size": 1,
        "file_name_field": "src",
        "fields": [
            { "name": "id_f", "source": "id", "type": "number" },
            { "name": "label", "source": "name" }
        ]
    })))
    .expect("build");
    let out = collect(node, Vec::new()).await.expect("run");
    assert_eq!(out.len(), 4, "batch_size 1 over 4 rows");
    let ids: Vec<f64> = out
        .iter()
        .flat_map(|b| b.column(0).as_primitive::<Float64Type>().values().to_vec())
        .collect();
    assert_eq!(ids, vec![1.0, 2.0, 11.0, 12.0]);
    let srcs: Vec<String> = out
        .iter()
        .flat_map(|b| {
            b.column(2)
                .as_string::<i32>()
                .iter()
                .map(|s| s.expect("src").to_owned())
                .collect::<Vec<_>>()
        })
        .collect();
    assert!(srcs[0].ends_with("part-1.parquet"));
    assert!(srcs[2].ends_with("part-2.parquet"));
}

/// Missing source column fails with a clear diagnostic.
#[tokio::test]
async fn reports_missing_column() {
    let dir = tempfile::tempdir().expect("tempdir");
    let p = dir.path().join("one.parquet");
    write_parquet(&p, &sample_batch(0));

    let node = ParquetInput::build(config(json!({
        "file": p.to_string_lossy(),
        "fields": [{ "name": "nope" }]
    })))
    .expect("build");
    let err = collect(node, Vec::new()).await.expect_err("missing col");
    assert!(err.summary.contains("nope"));
}
