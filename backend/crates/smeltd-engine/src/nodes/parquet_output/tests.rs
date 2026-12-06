//! Unit tests for `parquet_output`.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray};
use serde_json::json;

use super::{ParquetOutput, ParquetOutputConfig};
use crate::nodes::parquet_input::ParquetInput;
use crate::nodes::testing::{collect, config};
use crate::registry::NodeSpec;

/// Sample batch with integer, text (with null), and float columns.
fn sample_batch() -> RecordBatch {
    let id: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3]));
    let name: ArrayRef = Arc::new(StringArray::from(vec![Some("a"), None, Some("c")]));
    let price: ArrayRef = Arc::new(Float64Array::from(vec![1.5, 2.5, 3.5]));
    RecordBatch::try_from_iter([("id", id), ("name", name), ("price", price)]).expect("batch")
}

/// Config validation catches empty file, zero row_group_size, and bad/duplicate fields.
#[test]
fn checks_config() {
    for bad in [
        json!({ "file": "   " }),
        json!({ "file": "out.parquet", "row_group_size": 0 }),
        json!({ "file": "out.parquet", "fields": [] }),
        json!({ "file": "out.parquet", "fields": [{ "name": "" }] }),
        json!({ "file": "out.parquet", "fields": [{ "name": "a", "key": " " }] }),
        json!({ "file": "out.parquet", "fields": [{ "name": "a" }, { "name": "b", "key": "a" }] }),
    ] {
        let cfg: ParquetOutputConfig = config(bad);
        assert!(ParquetOutput::build(cfg).is_err());
    }
}

/// Round-trips records across all compression codecs, with projection and renaming.
#[tokio::test]
async fn writes_and_round_trips_all_codecs() {
    let dir = tempfile::tempdir().expect("tempdir");
    let batch = sample_batch();

    for codec in ["snappy", "zstd", "gzip", "lz4", "uncompressed"] {
        let path = dir.path().join(format!("{codec}.parquet"));
        let out_node = ParquetOutput::build(config(json!({
            "file": path.to_string_lossy(),
            "compression": codec,
            "row_group_size": 2,
            "fields": [
                { "name": "id" },
                { "name": "name", "key": "label" }
            ]
        })))
        .expect("build writer");
        let passed = collect(out_node, vec![batch.clone()]).await.expect("write");
        assert_eq!(passed.len(), 1);
        assert_eq!(passed[0], batch, "writer passes incoming batch unchanged");

        let in_node = ParquetInput::build(config(json!({
            "file": path.to_string_lossy()
        })))
        .expect("build reader");
        let back = collect(in_node, Vec::new()).await.expect("read");
        assert_eq!(
            back.len(),
            2,
            "row_group_size 2 splits 3 rows into 2 row groups"
        );
        assert_eq!(back[0].num_columns(), 2);
        assert_eq!(back[0].schema().field(1).name(), "label");
        let ids: Vec<i64> = back
            .iter()
            .flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec())
            .collect();
        assert_eq!(ids, vec![1, 2, 3]);
    }
}

/// Writing zero batches still produces a valid empty Parquet file.
#[tokio::test]
async fn handles_empty_stream() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("empty.parquet");
    let out_node = ParquetOutput::build(config(json!({
        "file": path.to_string_lossy()
    })))
    .expect("build");
    let passed = collect(out_node, Vec::new()).await.expect("write empty");
    assert!(passed.is_empty());
    assert!(path.exists());

    let in_node = ParquetInput::build(config(json!({
        "file": path.to_string_lossy()
    })))
    .expect("build reader");
    let back = collect(in_node, Vec::new()).await.expect("read empty");
    assert!(back.is_empty());
}
